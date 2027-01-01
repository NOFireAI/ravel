//! `ravel-cli erase` subcommands (ADR-0064 decision 1): submit and
//! inspect selective (GDPR/CCPA subject) erasure requests.
//!
//! Erasure is an operator/compliance workflow, deliberately not a tenant-facing
//! HTTP endpoint in v1 (ADR-0064 decision 1, rejected alternatives). Like
//! `ravel-cli hold set/clear` (ADR-0048/ADR-0055, the only production mechanism
//! to place a legal hold), these subcommands run under the deployment's
//! **Admin** credential: ADR-0055 §6 (amended by this epic) grants Admin, and
//! only Admin, `CreateIfAbsent` write on `t/*/*/del/**`. The CLI performs no
//! credential check of its own -- gating is the object-store IAM policy the CLI
//! is configured with, exactly as with `hold set/clear` -- so running it
//! against a bucket whose credential lacks that grant fails at the `put` with
//! `AccessDenied`.
//!
//! `submit` builds an immutable [`ErasureRequest`] and writes it `.dreq` with
//! `CreateIfAbsent`; a retry of the same request id is idempotent. `status`
//! reports whether a request is still pending (a `.dreq` with no `.done`),
//! completed (a `.done` exists, carrying per-bucket dropped counts and any
//! deferral cause), or unknown, then the legal-hold notice of ADR-4747
//! decision (c) when an active hold keeps catalog objects of the tenant and
//! signal that the current catalog HEAD does not name.
//!
//! `verify` (ADR-5060 decision 5.4) reads, and never writes, what HEAD and
//! the served set establish for one completed request, and answers unknown
//! wherever it has no evidence either way.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::sync::Arc;

use ravel_commit::erasure;
use ravel_commit::keys;
use ravel_maintain::{CompactorConfig, LeaseCheck, LegalHoldCheck};
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, StoreError, list_all};
use ravel_proto::catalog::v1::SnapshotHead;
use ravel_proto::commit::v1::{
    CompactionRecord, ErasureCompletion, ErasureDeferralCause, ErasurePredicateMatcher,
    ErasureRequest, RewriteRecord,
};
use ravel_types::{Signal, TenantHash, TenantId};
use uuid::Uuid;

use crate::maintain::SignalArg;

/// Parse a `key=value` predicate matcher argument. The key must be non-empty
/// (an empty key is rejected by [`erasure::validate_request`] too, but catching
/// it here gives a clearer message against the CLI argument). The value may be
/// empty and may itself contain `=`, so only the first `=` splits.
pub fn parse_matcher(s: &str) -> anyhow::Result<(String, String)> {
    match s.split_once('=') {
        Some((key, value)) if !key.is_empty() => Ok((key.to_string(), value.to_string())),
        _ => anyhow::bail!(
            "matcher {s:?} must be in key=value form with a non-empty key (e.g. user_id=u123)"
        ),
    }
}

/// Whether [`submit`] wrote a fresh request or found one already present.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitOutcome {
    /// A fresh `.dreq` was written.
    Created,
    /// A `.dreq` for this request id already existed and was left untouched
    /// (the idempotent-retry path, `CreateIfAbsent` semantics). Reached only
    /// when the existing record defines the same erasure as this submission.
    AlreadyPresent,
}

/// A reason [`submit`] refused to record a request without surfacing a plain
/// store error. Currently one case.
#[derive(Debug, thiserror::Error)]
pub enum SubmitError {
    /// A `.dreq` already exists under this `request_id`, but it defines a
    /// *different* erasure (different predicate matchers or window bounds) than
    /// the request just submitted. `request_id` is operator-chosen (often a
    /// DSAR ticket id) and the payload is PII-bearing, so this must fail loudly
    /// rather than report a false [`SubmitOutcome::AlreadyPresent`]: a silent
    /// success would signal that the new subject was erased and start a
    /// compliance (GDPR) clock on data never touched for the corrected
    /// predicate. Erasure requests are immutable, so the fix is a new
    /// `request_id`, not an overwrite.
    #[error(
        "a conflicting erasure request already exists under request_id {request_id} \
         with different predicate matchers or window bounds; it was NOT overwritten. \
         Erasure requests are immutable -- submit the corrected request under a new request_id"
    )]
    ConflictingRequest { request_id: Uuid },
}

/// `erase submit`: build an [`ErasureRequest`] from a predicate (a conjunction
/// of exact-match matchers plus an optional event-time window) and an optional
/// free-text reason, and write it `.dreq` with `CreateIfAbsent`. Prints the
/// assigned `request_id` and the key it landed at.
///
/// `request_id` and `now_ns` are caller-supplied (the CLI generates a fresh
/// UUID and reads the wall clock; tests inject fixed values), matching this
/// repo's injected-clock discipline. Because `now_ns` is stamped into
/// `created_unix_ns` on every call, two submissions of the same `request_id`
/// are never byte-identical, even when they define exactly the same erasure.
/// Idempotency is therefore defined over the erasure-defining fields -- the
/// predicate matchers and the event-time window bounds -- not the encoded
/// bytes. On a `CreateIfAbsent` rejection this reads the stored record back and
/// compares those fields: a genuine retry (same fields) reports
/// [`SubmitOutcome::AlreadyPresent`] and leaves the original intact, while a
/// request that reuses the `request_id` to define a *different* erasure is a
/// [`SubmitError::ConflictingRequest`], never a silent success.
#[allow(clippy::too_many_arguments)]
pub async fn submit(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    signal: SignalArg,
    matchers: Vec<(String, String)>,
    window_start_ns: i64,
    window_end_ns: i64,
    reason: String,
    request_id: Uuid,
    now_ns: i64,
) -> anyhow::Result<SubmitOutcome> {
    let tenant_hash = TenantId::new(tenant).hash();
    let sig = signal.to_signal();
    let predicate: Vec<ErasurePredicateMatcher> = matchers
        .into_iter()
        .map(|(key, value)| ErasurePredicateMatcher { key, value })
        .collect();
    let record = ErasureRequest {
        format_version: erasure::FORMAT_VERSION,
        tenant_hash: tenant_hash.0.to_vec(),
        signal: ravel_commit::signal::to_proto(sig) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: now_ns,
        predicate,
        window_start_ns,
        window_end_ns,
        reason,
    };
    // Validate before writing: an empty predicate matches every record, which
    // for an irreversible erasure is catastrophic, so the codec rejects it and
    // so must this submit (ADR-0064 decision 1).
    erasure::validate_request(&record)
        .map_err(|err| anyhow::anyhow!("refusing to submit a malformed erasure request: {err}"))?;

    let key = keys::erasure_request_key(&tenant_hash, sig, request_id)
        .map_err(|err| anyhow::anyhow!("failed to build erasure request key: {err}"))?;
    let body = erasure::encode_request(&record);

    match store.put(&key, body, PutOptions::create_if_absent()).await {
        Ok(_) => {
            println!("submitted erasure request {request_id}");
            println!("  key: {key}");
            Ok(SubmitOutcome::Created)
        }
        Err(StoreError::AlreadyExists) => {
            // CreateIfAbsent rejected the write: a `.dreq` already exists at
            // this key. That is a genuine idempotent retry only if the stored
            // record defines the *same* erasure. Read it back and compare the
            // erasure-defining fields; do NOT compare encoded bytes, because
            // `created_unix_ns` carries a fresh `now_ns` per call and a true
            // retry is therefore never byte-identical to the original.
            let existing = store.get(&key, GetRange::Full).await.map_err(|err| {
                anyhow::anyhow!("failed to read existing erasure request {key}: {err}")
            })?;
            let existing = erasure::decode_request(&existing.data).map_err(|err| {
                anyhow::anyhow!("existing erasure request {key} is corrupt: {err}")
            })?;
            if same_erasure(&existing, &record) {
                println!(
                    "erasure request {request_id} already present (idempotent retry); left untouched"
                );
                println!("  key: {key}");
                Ok(SubmitOutcome::AlreadyPresent)
            } else {
                Err(SubmitError::ConflictingRequest { request_id }.into())
            }
        }
        Err(err) => Err(anyhow::anyhow!(
            "failed to write erasure request {key}: {err}"
        )),
    }
}

/// The most erasure requests one `erase submit` fans out to under an IPCrypt
/// policy (ADR-2993 decision 8).
pub const MAX_IPCRYPT_REQUESTS: usize = 16;

/// One matcher whose key has an IPCrypt rule for the request's signal, and
/// the epoch its value was encrypted under in one planned request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedMatcher {
    /// The matcher's key, as written on the command line.
    pub key: String,
    /// The rule's key, as written in the policy.
    pub rule_key: String,
    pub epoch: u32,
}

/// One erasure request `erase submit` will write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedRequest {
    pub request_id: Uuid,
    /// The full matcher set, encrypted values in place.
    pub matchers: Vec<(String, String)>,
    /// The encrypted matchers, in matcher order.
    pub epochs: Vec<EncryptedMatcher>,
}

/// A [`PlannedRequest`]'s matchers and epochs, before its id is assigned.
type PlanDraft = (Vec<(String, String)>, Vec<EncryptedMatcher>);

/// One matcher's candidate values: the value unchanged, or one ciphertext
/// per epoch of its rule.
enum MatcherValues {
    Plain(String),
    Encrypted {
        rule_key: String,
        values: Vec<(u32, String)>,
    },
}

/// The request id of one request in a multi-request fan-out: a UUID-shaped
/// blake3 hash of the base id and the request's epochs, so retrying the
/// command with the same base id re-submits the same requests.
pub fn derived_request_id(base: Uuid, epochs: &[EncryptedMatcher]) -> Uuid {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"ravel-cli erase submit ipcrypt epoch request v1\0");
    hasher.update(base.as_bytes());
    for matcher in epochs {
        hasher.update(&(matcher.key.len() as u64).to_le_bytes());
        hasher.update(matcher.key.as_bytes());
        hasher.update(&matcher.epoch.to_le_bytes());
    }
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}

/// The rule `rules` hold for matcher key `key` on `signal`: looked up by the
/// key's sanitized form for metrics, by the raw key otherwise.
fn rule_for<'a>(
    rules: &'a ravel_ipcrypt::rules::TenantRules,
    signal: SignalArg,
    key: &str,
) -> Option<ravel_ipcrypt::rules::RuleInfo<'a>> {
    if signal == SignalArg::Metrics {
        rules.lookup_label(&crate::ipcrypt::sanitize_rule_key(key))
    } else {
        rules.lookup_raw(key)
    }
}

/// Plan the requests `matchers` become under `tenant`'s IPCrypt `rules`
/// (ADR-2993 decision 8). A matcher whose key has a rule for `signal` (looked
/// up by its sanitized form for metrics, by its raw key otherwise) carries
/// that rule's ciphertext, and the plan holds one request per combination of
/// the encrypted matchers' epochs (the rule's `epoch`, then each of its
/// `retired_epochs`). The matcher key stays as written. A value that is not
/// an address, and an empty value, stay unchanged. More than
/// [`MAX_IPCRYPT_REQUESTS`] requests is refused, naming the rules. With one
/// request it carries `base_id`; with several, each carries
/// [`derived_request_id`].
pub fn plan_requests(
    policy: &crate::ipcrypt::IpcryptPolicy,
    rules: &ravel_ipcrypt::rules::TenantRules,
    tenant: &str,
    signal: SignalArg,
    matchers: Vec<(String, String)>,
    base_id: Uuid,
) -> anyhow::Result<Vec<PlannedRequest>> {
    let mut candidates = Vec::with_capacity(matchers.len());
    for (key, value) in &matchers {
        let info = if value.is_empty() {
            None
        } else {
            rule_for(rules, signal, key)
        };
        let Some(info) = info else {
            candidates.push(MatcherValues::Plain(value.clone()));
            continue;
        };
        let mut values = Vec::with_capacity(1 + info.retired_epochs.len());
        for epoch in std::iter::once(info.epoch).chain(info.retired_epochs.iter().copied()) {
            let Some(epoch_key) = policy.epoch_key(tenant, info.variant, epoch)? else {
                anyhow::bail!(crate::ipcrypt::NO_DEPLOYMENT_KEY);
            };
            match epoch_key.encrypt(value) {
                (encrypted, ravel_ipcrypt::render::RenderOutcome::Encrypted) => {
                    values.push((epoch, encrypted));
                }
                (_, ravel_ipcrypt::render::RenderOutcome::Unparsed) => {
                    values.clear();
                    break;
                }
            }
        }
        if values.is_empty() {
            candidates.push(MatcherValues::Plain(value.clone()));
        } else {
            candidates.push(MatcherValues::Encrypted {
                rule_key: info.raw_key.to_string(),
                values,
            });
        }
    }

    let total = candidates.iter().try_fold(1usize, |acc, c| match c {
        MatcherValues::Plain(_) => Some(acc),
        MatcherValues::Encrypted { values, .. } => acc.checked_mul(values.len()),
    });
    if total.is_none_or(|n| n > MAX_IPCRYPT_REQUESTS) {
        let multiplying: Vec<String> = matchers
            .iter()
            .zip(&candidates)
            .filter_map(|((key, _), c)| match c {
                MatcherValues::Encrypted { rule_key, values } if values.len() > 1 => {
                    let epochs: Vec<String> = values.iter().map(|(e, _)| e.to_string()).collect();
                    Some(format!(
                        "rule {rule_key:?} (matcher {key:?}) has epochs [{}]",
                        epochs.join(", ")
                    ))
                }
                _ => None,
            })
            .collect();
        let count = total.map_or_else(|| "too many".to_string(), |n| n.to_string());
        anyhow::bail!(
            "refusing to submit: the IPCrypt-encrypted matchers need one erasure request per \
             combination of their rules' epochs, {count} requests, more than \
             {MAX_IPCRYPT_REQUESTS}: {}. Drop retired_epochs whose data has aged out of \
             retention, or submit fewer encrypted matchers per command. Nothing was submitted",
            multiplying.join("; ")
        );
    }

    let mut plans: Vec<PlanDraft> = vec![(Vec::with_capacity(matchers.len()), Vec::new())];
    for ((key, _), candidate) in matchers.iter().zip(candidates) {
        match candidate {
            MatcherValues::Plain(value) => {
                for (set, _) in &mut plans {
                    set.push((key.clone(), value.clone()));
                }
            }
            MatcherValues::Encrypted { rule_key, values } => {
                let mut next = Vec::with_capacity(plans.len() * values.len());
                for (set, epochs) in &plans {
                    for (epoch, encrypted) in &values {
                        let mut set = set.clone();
                        set.push((key.clone(), encrypted.clone()));
                        let mut epochs = epochs.clone();
                        epochs.push(EncryptedMatcher {
                            key: key.clone(),
                            rule_key: rule_key.clone(),
                            epoch: *epoch,
                        });
                        next.push((set, epochs));
                    }
                }
                plans = next;
            }
        }
    }
    let single = plans.len() == 1;
    Ok(plans
        .into_iter()
        .map(|(matchers, epochs)| PlannedRequest {
            request_id: if single {
                base_id
            } else {
                derived_request_id(base_id, &epochs)
            },
            matchers,
            epochs,
        })
        .collect())
}

/// What [`submit_with_ipcrypt`] submitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IpcryptSubmitReport {
    pub base_id: Uuid,
    pub requests: Vec<(PlannedRequest, SubmitOutcome)>,
    pub created: usize,
    pub already_present: usize,
}

/// Refuse a plaintext matcher whose key has no rule for `signal`: an
/// ordinary matcher already submits that value as written.
fn check_plaintext_matchers(
    rules: &ravel_ipcrypt::rules::TenantRules,
    signal: SignalArg,
    plaintext: &[(String, String)],
) -> anyhow::Result<()> {
    let unruled: Vec<String> = plaintext
        .iter()
        .filter(|(key, _)| rule_for(rules, signal, key).is_none())
        .map(|(key, _)| format!("{key:?}"))
        .collect();
    if !unruled.is_empty() {
        anyhow::bail!(
            "refusing to erase submit: --plaintext-matcher keys {} have no IPCrypt rule for \
             --signal {}, so an ordinary --matcher already submits their values as written. \
             Nothing was written",
            unruled.join(", "),
            signal_name(signal)
        );
    }
    Ok(())
}

/// `signal` as `--signal` spells it.
fn signal_name(signal: SignalArg) -> String {
    use clap::ValueEnum;
    signal
        .to_possible_value()
        .map(|value| value.get_name().to_string())
        .unwrap_or_default()
}

/// `word` as one shell word: unchanged when it holds only characters a shell
/// leaves alone, single-quoted otherwise.
pub(crate) fn shell_word(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.:/@%+=,".contains(c));
    if plain {
        word.to_string()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

/// `erase submit` under an IPCrypt policy (ADR-2993 decision 8 and its
/// erasure amendment): [`plan_requests`] over `matchers`, then the
/// `sys/ipcrypt/policy` marker check
/// ([`crate::ipcrypt::IpcryptPolicy::check_marker_for_erasure`], which never
/// writes the marker), then one [`submit`] per planned request.
///
/// `plaintext` matchers are added to every request exactly as written, with
/// no encryption and no epoch fan-out of their own. Each must name a key that
/// has a rule for `signal`, and none may be combined with a matcher the plan
/// encrypts; both refusals come before anything is written. A warning naming
/// their keys goes to `warnings` before the first request is submitted.
///
/// A failure part-way names the base id, so rerunning with it as
/// `--request-id` finishes the requests left out; a conflicting request is
/// the exception, since a rerun derives the same id and conflicts again. Past
/// one request, the output lists each derived id with its `erase status`
/// command, because nothing is stored under the base id. `cli_flags` are the
/// top-level store and tenancy flags that command needs, printed between
/// `ravel-cli` and `erase` since they are not accepted after the subcommand.
#[allow(clippy::too_many_arguments)]
pub async fn submit_with_ipcrypt(
    store: Arc<dyn ObjectStoreBackend>,
    policy: &crate::ipcrypt::IpcryptPolicy,
    tenant: &str,
    signal: SignalArg,
    matchers: Vec<(String, String)>,
    plaintext: Vec<(String, String)>,
    window_start_ns: i64,
    window_end_ns: i64,
    reason: String,
    base_id: Uuid,
    now_ns: i64,
    cli_flags: &[String],
    out: &mut dyn std::io::Write,
    warnings: &mut dyn std::io::Write,
) -> anyhow::Result<IpcryptSubmitReport> {
    let rules = policy.rules_for(tenant)?;
    check_plaintext_matchers(&rules, signal, &plaintext)?;
    let mut plans = plan_requests(policy, &rules, tenant, signal, matchers, base_id)?;
    // Every plan encrypts the same matchers; only their epochs differ.
    let encrypted_keys: Vec<String> = plans
        .first()
        .map(|plan| plan.epochs.iter().map(|m| m.key.clone()).collect())
        .unwrap_or_default();
    if !plaintext.is_empty() && !encrypted_keys.is_empty() {
        let quote = |keys: Vec<&String>| -> String {
            keys.iter()
                .map(|k| format!("{k:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        anyhow::bail!(
            "refusing to erase submit: --plaintext-matcher on {} is combined with --matcher on \
             {}, which the IPCrypt policy encrypts. Matchers in one request are a conjunction: \
             data written before the rules holds raw values for both keys and data written \
             after holds ciphertext for both, so no record could match. Submit one command \
             with plaintext matchers and one without. Nothing was written",
            quote(plaintext.iter().map(|(k, _)| k).collect()),
            quote(encrypted_keys.iter().collect())
        );
    }
    for plan in &mut plans {
        plan.matchers.extend(plaintext.iter().cloned());
    }
    let encrypted_keys: Vec<&str> = encrypted_keys.iter().map(String::as_str).collect();
    policy
        .check_marker_for_erasure(store.as_ref(), &encrypted_keys)
        .await?;
    if !plaintext.is_empty() {
        let mut seen = HashSet::new();
        let keys: Vec<String> = plaintext
            .iter()
            .filter(|(k, _)| seen.insert(k.as_str()))
            .map(|(k, _)| format!("{k:?}"))
            .collect();
        writeln!(
            warnings,
            "warning: --plaintext-matcher values for {} are submitted unencrypted, so the \
             erasure log will store them in the clear",
            keys.join(", ")
        )?;
    }
    let total = plans.len();
    if total > 1 {
        writeln!(
            out,
            "erasure base request id {base_id}: submitting {total} requests, one per IPCrypt \
             epoch combination"
        )?;
    }
    let mut report = IpcryptSubmitReport {
        base_id,
        requests: Vec::with_capacity(total),
        created: 0,
        already_present: 0,
    };
    for (done, plan) in plans.into_iter().enumerate() {
        let outcome = submit(
            store.clone(),
            tenant,
            signal,
            plan.matchers.clone(),
            window_start_ns,
            window_end_ns,
            reason.clone(),
            plan.request_id,
            now_ns,
        )
        .await
        .map_err(|err| {
            if total == 1 {
                err
            } else if err.downcast_ref::<SubmitError>().is_some() {
                // A conflicting request is not finished by a rerun, which
                // would derive the same id and conflict again.
                err.context(format!(
                    "erasure request {} failed after {done} of {total} were submitted",
                    plan.request_id
                ))
            } else {
                err.context(format!(
                    "erasure request {} failed after {done} of {total} were submitted; rerun \
                     with --request-id {base_id} to finish",
                    plan.request_id
                ))
            }
        })?;
        match outcome {
            SubmitOutcome::Created => report.created += 1,
            SubmitOutcome::AlreadyPresent => report.already_present += 1,
        }
        report.requests.push((plan, outcome));
    }
    if total > 1 {
        writeln!(
            out,
            "erasure base request id {base_id} (nothing is stored under it; erase status takes \
             each id below):"
        )?;
        for (plan, _) in &report.requests {
            let epochs: Vec<String> = plan
                .epochs
                .iter()
                .map(|m| {
                    if m.rule_key == m.key {
                        format!("{} epoch {}", m.key, m.epoch)
                    } else {
                        format!("{} (rule {}) epoch {}", m.key, m.rule_key, m.epoch)
                    }
                })
                .collect();
            writeln!(out, "  {} ({})", plan.request_id, epochs.join(", "))?;
            writeln!(
                out,
                "    ravel-cli {}erase status --tenant {} --signal {} --request-id {}",
                cli_flags
                    .iter()
                    .map(|word| format!("{} ", shell_word(word)))
                    .collect::<String>(),
                shell_word(tenant),
                signal_name(signal),
                plan.request_id
            )?;
        }
        writeln!(
            out,
            "{total} erasure requests: {} created, {} already present",
            report.created, report.already_present
        )?;
    }
    Ok(report)
}

/// Whether two erasure requests define the *same* erasure: they agree on every
/// field that determines which records get dropped. That is the predicate
/// matchers (compared as an unordered multiset, since matcher order is not
/// significant to the conjunction) and the event-time window bounds. Fields
/// that do not change what is erased are ignored -- notably `created_unix_ns`
/// (a fresh wall-clock read on every submit) and the free-text `reason` -- so a
/// genuine idempotent retry compares equal despite never being byte-identical.
/// The `request_id`, `signal`, and `tenant_hash` are not compared here because
/// they are encoded in the object key: two records reaching this comparison
/// already share a key and therefore all three.
fn same_erasure(a: &ErasureRequest, b: &ErasureRequest) -> bool {
    if a.window_start_ns != b.window_start_ns || a.window_end_ns != b.window_end_ns {
        return false;
    }
    let mut am: Vec<(&str, &str)> = a
        .predicate
        .iter()
        .map(|m| (m.key.as_str(), m.value.as_str()))
        .collect();
    let mut bm: Vec<(&str, &str)> = b
        .predicate
        .iter()
        .map(|m| (m.key.as_str(), m.value.as_str()))
        .collect();
    am.sort_unstable();
    bm.sort_unstable();
    am == bm
}

/// The resolved state of one erasure request (ADR-0064 decision 4). `.done`
/// is terminal, so it is checked first: a request with both a `.dreq` and a
/// `.done` (the pre-`.dreq`-removal window, §5) reports [`RequestState::Done`].
#[derive(Debug, Clone)]
pub enum RequestState {
    /// A `.dreq` exists and no `.done` does: the request is still pending.
    Pending(ErasureRequest),
    /// A `.done` exists: the erasure completed (possibly deferred).
    Done(ErasureCompletion),
    /// Neither a `.dreq` nor a `.done` exists for this id.
    Unknown,
}

/// Classify one request id for a (tenant, signal). Reads the `.done` first
/// (terminal), then the `.dreq`; a `NotFound` on either is the expected
/// "absent", any other store error is surfaced. A present-but-corrupt record
/// is a typed error, never silently treated as absent.
pub async fn request_state(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
    request_id: Uuid,
) -> anyhow::Result<RequestState> {
    let done_key = keys::erasure_completion_key(tenant_hash, signal, request_id)
        .map_err(|err| anyhow::anyhow!("failed to build completion key: {err}"))?;
    match store.get(&done_key, GetRange::Full).await {
        Ok(outcome) => {
            let completion = erasure::decode_completion(&outcome.data)
                .map_err(|err| anyhow::anyhow!("completion {done_key} is corrupt: {err}"))?;
            return Ok(RequestState::Done(completion));
        }
        Err(StoreError::NotFound) => {}
        Err(err) => return Err(anyhow::anyhow!("failed to read {done_key}: {err}")),
    }

    let dreq_key = keys::erasure_request_key(tenant_hash, signal, request_id)
        .map_err(|err| anyhow::anyhow!("failed to build request key: {err}"))?;
    match store.get(&dreq_key, GetRange::Full).await {
        Ok(outcome) => {
            let record = erasure::decode_request(&outcome.data)
                .map_err(|err| anyhow::anyhow!("request {dreq_key} is corrupt: {err}"))?;
            Ok(RequestState::Pending(record))
        }
        Err(StoreError::NotFound) => Ok(RequestState::Unknown),
        Err(err) => Err(anyhow::anyhow!("failed to read {dreq_key}: {err}")),
    }
}

/// `erase status`: report one request id, or (when `request_id` is `None`)
/// every request pending or completed for the (tenant, signal), on stdout.
pub async fn status(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    signal: SignalArg,
    request_id: Option<Uuid>,
) -> anyhow::Result<()> {
    status_to(
        &mut std::io::stdout(),
        store.as_ref(),
        tenant,
        signal,
        request_id,
    )
    .await
}

/// [`status`] writing to `out`: the lines `erase status` prints. After the
/// request lines comes [`hold_notice_line`] when
/// [`held_unnamed_catalog_objects`] is above 0. When that count fails, the
/// request lines are already written and the error says so.
pub async fn status_to(
    out: &mut impl Write,
    store: &dyn ObjectStoreBackend,
    tenant: &str,
    signal: SignalArg,
    request_id: Option<Uuid>,
) -> anyhow::Result<()> {
    let tenant_hash = TenantId::new(tenant).hash();
    let sig = signal.to_signal();

    match request_id {
        Some(id) => {
            let state = request_state(store, &tenant_hash, sig, id).await?;
            write_state(out, id, &state)?;
        }
        None => {
            let prefix = keys::del_prefix(&tenant_hash, sig);
            let metas = list_all(store, &prefix)
                .await
                .map_err(|err| anyhow::anyhow!("failed to list {prefix}: {err}"))?;
            // Collect distinct request ids in listing order, folding each
            // request's `.dreq`/`.done` pair to a single id. A key that parses
            // as neither shape is layout drift; skip it rather than fail the
            // whole status listing (it is not one of this command's records).
            let mut seen = HashSet::new();
            let mut ids = Vec::new();
            for meta in &metas {
                let id = keys::parse_erasure_request_key(&meta.key)
                    .map(|p| p.request_id)
                    .or_else(|_| {
                        keys::parse_erasure_completion_key(&meta.key).map(|p| p.request_id)
                    });
                if let Ok(id) = id
                    && seen.insert(id)
                {
                    ids.push(id);
                }
            }
            if ids.is_empty() {
                writeln!(
                    out,
                    "no erasure requests for tenant {tenant} signal {sig:?}"
                )?;
            }
            for id in ids {
                let state = request_state(store, &tenant_hash, sig, id).await?;
                write_state(out, id, &state)?;
            }
        }
    }

    let held = held_unnamed_catalog_objects(store, &tenant_hash, sig)
        .await
        .map_err(|err| {
            anyhow::anyhow!(
                "the request states above are complete, but the legal-hold notice for tenant \
                 {tenant} signal {sig:?} could not be computed: {err:#}"
            )
        })?;
    if held > 0 {
        writeln!(out, "{}", hold_notice_line(held))?;
    }
    Ok(())
}

/// The notice `erase status` prints when a legal hold keeps `held` catalog
/// objects of the tenant and signal that the current HEAD does not name
/// (ADR-4747 decision (c)). The wording is fixed by that decision.
pub fn hold_notice_line(held: u64) -> String {
    format!(
        "A legal hold keeps {held} unnamed catalog objects of this tenant and signal. \
         They may hold statistics of erased rows."
    )
}

/// The number of keys under `t/<tenant>/catalog/<signal>/snap/` and `idx/`
/// that the current catalog HEAD does not name and that an active legal hold
/// covers. Past the sweep's protection horizon these are the objects the
/// catalog sweep keeps because of a hold. No age gate applies here, so an
/// object younger than that horizon counts too.
///
/// Reads, in order: the hold refresh (LISTs and GETs under the tenant's audit
/// shard); then, only when an active hold prefix overlaps one of the two
/// catalog prefixes, every LIST page of `snap/`, every LIST page of `idx/`, one
/// GET of HEAD, and one GET of the rollup manifest when HEAD names one (field
/// 14, ADR-0118). The parts that manifest lists count as named, as they do for
/// the catalog sweep. Writes nothing.
///
/// An absent HEAD gives 0: the sweep keeps every object while HEAD is absent,
/// so no hold is what keeps them. A failed refresh, a failed LIST, a HEAD GET
/// failing other than not-found, a HEAD that does not decode (a newer version
/// included), and a named manifest that cannot be used, not-found included, are
/// errors.
pub async fn held_unnamed_catalog_objects(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
) -> anyhow::Result<u64> {
    let holds = LegalHoldCheck::refresh(store, tenant_hash)
        .await
        .map_err(|err| anyhow::anyhow!("failed to refresh legal holds: {err}"))?;
    let catalog_prefixes = [
        format!(
            "t/{}/catalog/{}/snap/",
            tenant_hash.to_hex(),
            signal.key_prefix()
        ),
        format!(
            "t/{}/catalog/{}/idx/",
            tenant_hash.to_hex(),
            signal.key_prefix()
        ),
    ];
    let reaches_catalog = holds.active_prefixes().iter().any(|held| {
        catalog_prefixes
            .iter()
            .any(|prefix| prefix.starts_with(held.as_str()) || held.starts_with(prefix.as_str()))
    });
    if !reaches_catalog {
        return Ok(0);
    }

    let mut listed = Vec::new();
    for prefix in &catalog_prefixes {
        listed.extend(
            list_all(store, prefix)
                .await
                .map_err(|err| anyhow::anyhow!("failed to list {prefix}: {err}"))?,
        );
    }

    let head_key = crate::catalog::head_key(tenant_hash, signal);
    let named = match store.get(&head_key, GetRange::Full).await {
        Ok(got) => {
            let head = ravel_catalog::decode_head(got.data.as_ref())
                .map_err(|err| anyhow::anyhow!("HEAD at {head_key} does not decode: {err}"))?;
            let mut named = head_named_keys(&head);
            if let Some(rollups) = &head.rollups {
                let manifest = crate::catalog::read_rollup_manifest(store, tenant_hash, rollups)
                    .await
                    .map_err(|err| {
                        anyhow::anyhow!(
                            "the rollup manifest {} that HEAD names cannot be used ({}): {err}",
                            rollups.key,
                            err.cause()
                        )
                    })?;
                let parts = manifest.days.into_iter().flat_map(|day| day.parts);
                named.extend(parts.map(|part| part.key));
            }
            named
        }
        Err(StoreError::NotFound) => return Ok(0),
        Err(err) => return Err(anyhow::anyhow!("failed to read {head_key}: {err}")),
    };

    let held = listed
        .iter()
        .filter(|meta| !named.contains(&meta.key) && holds.is_protected(&meta.key))
        .count();
    Ok(u64::try_from(held)?)
}

/// The keys a catalog HEAD itself names: every part key, each part's
/// column-statistics key and key-index leaf keys, the postings key and the
/// rollup manifest key. The `.rday` parts are named by the manifest, which
/// [`held_unnamed_catalog_objects`] reads.
fn head_named_keys(head: &SnapshotHead) -> HashSet<String> {
    let mut named = HashSet::new();
    for part in &head.parts {
        named.insert(part.key.clone());
        if let Some(column_stats) = &part.column_stats {
            named.insert(column_stats.key.clone());
        }
        named.extend(part.key_index.iter().map(|leaf| leaf.key.clone()));
    }
    if let Some(postings) = &head.postings {
        named.insert(postings.key.clone());
    }
    if let Some(rollups) = &head.rollups {
        named.insert(rollups.key.clone());
    }
    named
}

/// Human-readable name for an [`ErasureDeferralCause`], rejecting an unknown
/// enum value with its raw integer rather than misreading it (matching the
/// codec's own closed-enum discipline).
fn deferral_cause_name(raw: i32) -> String {
    match ErasureDeferralCause::try_from(raw) {
        Ok(ErasureDeferralCause::Unspecified) => "none (completed cleanly)".to_string(),
        Ok(ErasureDeferralCause::LegalHold) => "legal hold".to_string(),
        Err(_) => format!("unknown ({raw})"),
    }
}

/// Write one request's resolved state. Pending writes the predicate (which
/// necessarily names the subject -- the `.dreq` holds PII by design, and this
/// is the operator who submitted it); Done writes only the PII-free completion
/// evidence (per-bucket dropped counts, timestamps, deferral cause).
fn write_state(
    out: &mut impl Write,
    request_id: Uuid,
    state: &RequestState,
) -> std::io::Result<()> {
    match state {
        RequestState::Pending(record) => {
            writeln!(out, "{request_id}: PENDING")?;
            writeln!(out, "  created_unix_ns: {}", record.created_unix_ns)?;
            let predicate = record
                .predicate
                .iter()
                .map(|m| format!("{}={}", m.key, m.value))
                .collect::<Vec<_>>()
                .join(" AND ");
            writeln!(out, "  predicate: {predicate}")?;
            if record.window_start_ns != 0 || record.window_end_ns != 0 {
                writeln!(
                    out,
                    "  event-time window: [{}, {})",
                    record.window_start_ns, record.window_end_ns
                )?;
            } else {
                writeln!(out, "  event-time window: none (whole retained history)")?;
            }
            if !record.reason.is_empty() {
                writeln!(out, "  reason: {}", record.reason)?;
            }
        }
        RequestState::Done(completion) => {
            writeln!(out, "{request_id}: COMPLETED")?;
            writeln!(out, "  requested_unix_ns: {}", completion.requested_unix_ns)?;
            writeln!(out, "  completed_unix_ns: {}", completion.completed_unix_ns)?;
            writeln!(
                out,
                "  deferral cause: {}",
                deferral_cause_name(completion.deferral_cause)
            )?;
            let total: u64 = completion
                .bucket_drops
                .iter()
                .map(|d| d.dropped_count)
                .sum();
            writeln!(
                out,
                "  per-bucket dropped counts ({} bucket(s), {total} record(s) total):",
                completion.bucket_drops.len()
            )?;
            for drop in &completion.bucket_drops {
                writeln!(
                    out,
                    "    signal={} shard={} ingest_hour_bucket={} dropped_count={}",
                    drop.signal, drop.shard, drop.ingest_hour_bucket, drop.dropped_count
                )?;
            }
        }
        RequestState::Unknown => {
            writeln!(
                out,
                "{request_id}: UNKNOWN (no .dreq and no .done for this request id)"
            )?;
        }
    }
    Ok(())
}

// --- `erase verify` (ADR-5060 decision 5.4) ---

/// `erase verify` exit code: the request completed and every check verified.
pub const VERIFY_EXIT_VERIFIED: i32 = 0;
/// `erase verify` exit code: no check failed, but at least one has no
/// evidence either way.
pub const VERIFY_EXIT_UNKNOWN: i32 = 3;
/// `erase verify` exit code: a check found an object the completion's
/// rewrites superseded still served or still named by HEAD.
pub const VERIFY_EXIT_FAILED: i32 = 4;
/// `erase verify` exit code: the request has a `.dreq` and no `.done`.
pub const VERIFY_EXIT_PENDING: i32 = 5;
/// `erase verify` exit code: a store read failed (other than not-found), and
/// no check failed.
pub const VERIFY_EXIT_COULD_NOT_READ: i32 = 6;

/// The longest supersession chain the walk follows before it gives up and
/// reports unknown.
const MAX_CHAIN_DEPTH: usize = 64;

const VERIFY_NS_PER_HOUR: i64 = 3_600 * 1_000_000_000;

/// One check's answer, and the overall answer of `erase verify`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Verified,
    Unknown,
    Failed,
    Pending,
    CouldNotRead,
    /// The check did not run because the request is not completed.
    NotRun,
}

impl Verdict {
    /// The word the text report prints.
    pub fn label(self) -> &'static str {
        match self {
            Verdict::Verified => "verified",
            Verdict::Unknown => "unknown",
            Verdict::Failed => "failed",
            Verdict::Pending => "pending",
            Verdict::CouldNotRead => "could-not-read",
            Verdict::NotRun => "not run",
        }
    }

    /// The process exit code for this overall verdict.
    pub fn exit_code(self) -> i32 {
        match self {
            Verdict::Verified => VERIFY_EXIT_VERIFIED,
            Verdict::Failed => VERIFY_EXIT_FAILED,
            Verdict::Pending => VERIFY_EXIT_PENDING,
            Verdict::CouldNotRead => VERIFY_EXIT_COULD_NOT_READ,
            Verdict::Unknown | Verdict::NotRun => VERIFY_EXIT_UNKNOWN,
        }
    }
}

/// One object or record a check could not clear, with the reason.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Finding {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub reason: String,
}

impl Finding {
    fn keyed(key: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            key: Some(key.into()),
            reason: reason.into(),
        }
    }

    fn unkeyed(reason: impl Into<String>) -> Self {
        Self {
            key: None,
            reason: reason.into(),
        }
    }
}

/// What a check could not clear, by kind.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Findings {
    pub failed: Vec<Finding>,
    pub unknown: Vec<Finding>,
    pub could_not_read: Vec<Finding>,
}

impl Findings {
    fn verdict(&self) -> Verdict {
        if !self.failed.is_empty() {
            Verdict::Failed
        } else if !self.could_not_read.is_empty() {
            Verdict::CouldNotRead
        } else if !self.unknown.is_empty() {
            Verdict::Unknown
        } else {
            Verdict::Verified
        }
    }
}

/// What the request's own records say.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestRecordState {
    /// A `.done` exists and decodes.
    Completed,
    /// A `.dreq` exists and decodes, and no `.done` exists.
    Pending,
    /// Neither a `.dreq` nor a `.done` exists.
    Absent,
    /// A record exists but does not decode, or names another request.
    Unreadable,
    /// A record GET failed other than not-found.
    CouldNotRead,
}

/// Check (a): the request's `.dreq` and `.done`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RequestCheck {
    pub verdict: Verdict,
    pub state: RequestRecordState,
    /// Whether a decodable `.dreq` is present. It is removed some time after
    /// completion, which takes the event window with it.
    pub dreq_present: bool,
    pub requested_unix_ns: Option<i64>,
    pub completed_unix_ns: Option<i64>,
    pub deferral_cause: Option<String>,
    /// Buckets the completion's dropped counts name. Zero makes the HEAD
    /// check unknown, and the served-set check when it serves any object:
    /// nothing then says where the request's rewrites are.
    pub completion_buckets: usize,
    /// The request's event window, when the `.dreq` is present and has one.
    pub window_start_ns: Option<i64>,
    pub window_end_ns: Option<i64>,
    #[serde(flatten)]
    pub findings: Findings,
    pub notes: Vec<String>,
}

/// Check (b): the served set.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ServedSetCheck {
    pub verdict: Verdict,
    /// The shard count the resolve ran with, when one could be decided.
    pub shard_count: Option<u32>,
    /// Every object the resolved snapshot serves.
    pub objects_checked: u64,
    /// Objects cleared as outputs of a rewrite chain that applied the request.
    pub rewritten: u64,
    /// Objects cleared because their ingest hour opened after the request was
    /// acknowledged (plus the clock-skew allowance).
    pub after_request: u64,
    /// Objects cleared because their event range lies outside the request's
    /// window.
    pub outside_window: u64,
    #[serde(flatten)]
    pub findings: Findings,
}

/// Check (c): the folded HEAD.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct HeadCheck {
    pub verdict: Verdict,
    /// `None` when the check did not run or HEAD could not be read.
    pub head_present: Option<bool>,
    pub parts_read: u64,
    pub entries_checked: u64,
    /// Rewrite records found in the completion's buckets that applied the
    /// request.
    pub applying_rewrites: u64,
    /// Objects those rewrites superseded, down their chains.
    pub superseded_objects: u64,
    #[serde(flatten)]
    pub findings: Findings,
}

/// The whole `erase verify` answer. `--json` prints this struct.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct VerifyReport {
    pub tenant: String,
    pub signal: String,
    pub request_id: String,
    pub verdict: Verdict,
    pub exit_code: i32,
    pub request: RequestCheck,
    pub served_set: ServedSetCheck,
    pub head: HeadCheck,
}

/// The identity a served segment and a snapshot entry share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum ObjectId {
    L0 {
        shard: u32,
        hour: u32,
        writer_id: Uuid,
        epoch: u64,
        seq: u64,
    },
    L1 {
        shard: u32,
        hour: u32,
        input_set_hash: [u8; 32],
        part_index: u32,
    },
}

impl ObjectId {
    fn bucket(&self) -> (u32, u32) {
        match *self {
            ObjectId::L0 { shard, hour, .. } | ObjectId::L1 { shard, hour, .. } => (shard, hour),
        }
    }

    fn describe(&self) -> String {
        match self {
            ObjectId::L0 {
                shard,
                hour,
                writer_id,
                epoch,
                seq,
            } => format!("L0 shard={shard} hour={hour} writer={writer_id}.{epoch}.{seq}"),
            ObjectId::L1 {
                shard,
                hour,
                input_set_hash,
                part_index,
            } => format!(
                "L1 shard={shard} hour={hour} input_set={} part={part_index}",
                hex::encode(&input_set_hash[..8])
            ),
        }
    }
}

fn object_id_of_segment(segment: &ravel_catalog::SegmentRef) -> ObjectId {
    match &segment.level {
        ravel_catalog::SegmentLevel::L0 => ObjectId::L0 {
            shard: segment.shard,
            hour: segment.ingest_hour_bucket,
            writer_id: segment.writer_id,
            epoch: segment.writer_epoch,
            seq: segment.writer_seq,
        },
        ravel_catalog::SegmentLevel::L1 {
            input_set_hash,
            part_index,
        } => ObjectId::L1 {
            shard: segment.shard,
            hour: segment.ingest_hour_bucket,
            input_set_hash: *input_set_hash,
            part_index: *part_index,
        },
    }
}

/// A snapshot entry's identity, read the way the fold writes it: an L1 entry
/// carries its record's input-set hash in `writer_id` and its part index in
/// `writer_epoch`. `None` when the fields do not fit that shape.
fn object_id_of_entry(entry: &ravel_proto::catalog::v1::SnapshotEntry) -> Option<ObjectId> {
    if entry.level == 0 {
        let writer_id: [u8; 16] = entry.writer_id.as_slice().try_into().ok()?;
        Some(ObjectId::L0 {
            shard: entry.shard,
            hour: entry.ingest_hour_bucket,
            writer_id: Uuid::from_bytes(writer_id),
            epoch: entry.writer_epoch,
            seq: entry.writer_seq,
        })
    } else {
        let input_set_hash: [u8; 32] = entry.writer_id.as_slice().try_into().ok()?;
        Some(ObjectId::L1 {
            shard: entry.shard,
            hour: entry.ingest_hour_bucket,
            input_set_hash,
            part_index: u32::try_from(entry.writer_epoch).ok()?,
        })
    }
}

/// The data-object key a snapshot entry names, for the report, or the
/// identity when the key cannot be built.
fn entry_display_key(
    tenant_hash: &TenantHash,
    signal: Signal,
    id: &ObjectId,
    entry: &ravel_proto::catalog::v1::SnapshotEntry,
) -> String {
    let content_hash: Option<[u8; 32]> = entry.content_hash.as_slice().try_into().ok();
    let built = content_hash.and_then(|content_hash| match *id {
        ObjectId::L0 {
            shard,
            writer_id,
            epoch,
            seq,
            ..
        } => keys::data_key(
            tenant_hash,
            signal,
            shard,
            writer_id,
            epoch,
            seq,
            &content_hash,
        )
        .ok(),
        ObjectId::L1 {
            shard,
            hour,
            input_set_hash,
            part_index,
        } => keys::l1_part_key(
            tenant_hash,
            signal,
            shard,
            hour,
            &hex::encode(&input_set_hash[..8]),
            part_index,
            &hex::encode(&content_hash[..8]),
        )
        .ok(),
    });
    built.unwrap_or_else(|| id.describe())
}

/// Whether a rewrite's applied request id names `request_id`. Ids compare as
/// UUIDs, so case and hyphenation do not matter.
fn names_request(drop_request_id: &str, request_id: Uuid) -> bool {
    Uuid::parse_str(drop_request_id).is_ok_and(|id| id == request_id)
}

/// One compaction or rewrite record as the verify walk loaded it.
#[derive(Debug, Clone)]
enum ChainLoad {
    Rewrite(Box<RewriteRecord>),
    Compaction(Box<CompactionRecord>),
    Missing,
    Unreadable(String),
    CouldNotRead(String),
}

/// Records loaded once per verify run, by key.
#[derive(Default)]
struct RecordCache {
    loaded: HashMap<String, ChainLoad>,
}

impl RecordCache {
    async fn load(&mut self, store: &dyn ObjectStoreBackend, key: &str) -> ChainLoad {
        if let Some(hit) = self.loaded.get(key) {
            return hit.clone();
        }
        let filename = key.rsplit('/').next().unwrap_or(key);
        let load = match store.get(key, GetRange::Full).await {
            Ok(got) => {
                if filename.starts_with("rw.") {
                    match erasure::decode_rewrite(&got.data) {
                        Ok(record) => ChainLoad::Rewrite(Box::new(record)),
                        Err(err) => {
                            ChainLoad::Unreadable(format!("rewrite record {key} is corrupt: {err}"))
                        }
                    }
                } else if filename.starts_with("l1.") {
                    match ravel_commit::record::decode_compaction(&got.data) {
                        Ok(record) => ChainLoad::Compaction(Box::new(record)),
                        Err(err) => ChainLoad::Unreadable(format!(
                            "compaction record {key} is corrupt: {err}"
                        )),
                    }
                } else {
                    ChainLoad::Unreadable(format!(
                        "{key} is neither a rewrite nor a compaction record key"
                    ))
                }
            }
            Err(StoreError::NotFound) => ChainLoad::Missing,
            Err(err) => ChainLoad::CouldNotRead(format!("failed to read {key}: {err}")),
        };
        self.loaded.insert(key.to_string(), load.clone());
        load
    }
}

/// Where a served or HEAD-named L1 part's supersession chain leads.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ChainAnswer {
    /// A rewrite on the chain, at this key, applied the request.
    Applied,
    /// The chain ends without a rewrite that applied the request.
    NotApplied(String),
    /// The chain cannot be followed to an answer.
    Unknown(String),
    CouldNotRead(String),
}

/// Follow an L1 part's record down its `superseded_record_key` chain until a
/// rewrite that applied `request_id`, a compaction or raw-input rewrite that
/// did not, or a record that cannot be read.
#[allow(clippy::too_many_arguments)]
async fn chain_answer(
    store: &dyn ObjectStoreBackend,
    cache: &mut RecordCache,
    tenant_hash: &TenantHash,
    signal: Signal,
    shard: u32,
    hour: u32,
    input_set_hash: &[u8; 32],
    request_id: Uuid,
) -> ChainAnswer {
    let hash16 = hex::encode(&input_set_hash[..8]);
    let (rw_key, l1_key) = match (
        keys::rewrite_record_key(tenant_hash, signal, shard, hour, &hash16),
        keys::compaction_record_key(tenant_hash, signal, shard, hour, &hash16),
    ) {
        (Ok(rw), Ok(l1)) => (rw, l1),
        (Err(err), _) | (_, Err(err)) => {
            return ChainAnswer::Unknown(format!("cannot build its record key: {err}"));
        }
    };
    let mut key = match cache.load(store, &rw_key).await {
        ChainLoad::Rewrite(record) if record.input_set_hash.as_slice() == input_set_hash => rw_key,
        ChainLoad::Rewrite(_) => {
            return ChainAnswer::Unknown(format!(
                "rewrite record {rw_key} carries another input-set hash than the part"
            ));
        }
        ChainLoad::Missing => {
            return match cache.load(store, &l1_key).await {
                ChainLoad::Compaction(record)
                    if record.input_set_hash.as_slice() == input_set_hash =>
                {
                    ChainAnswer::NotApplied(format!(
                        "an output of compaction record {l1_key}; no rewrite that applied the \
                         request superseded it"
                    ))
                }
                ChainLoad::Compaction(_) => ChainAnswer::Unknown(format!(
                    "compaction record {l1_key} carries another input-set hash than the part"
                )),
                ChainLoad::Missing => ChainAnswer::Unknown(format!(
                    "neither {rw_key} nor {l1_key} exists, so nothing says which records this \
                     part holds"
                )),
                ChainLoad::Unreadable(reason) => ChainAnswer::Unknown(reason),
                ChainLoad::CouldNotRead(reason) => ChainAnswer::CouldNotRead(reason),
                ChainLoad::Rewrite(_) => {
                    ChainAnswer::Unknown(format!("{l1_key} decoded as a rewrite record"))
                }
            };
        }
        ChainLoad::Compaction(_) => {
            return ChainAnswer::Unknown(format!("{rw_key} decoded as a compaction record"));
        }
        ChainLoad::Unreadable(reason) => return ChainAnswer::Unknown(reason),
        ChainLoad::CouldNotRead(reason) => return ChainAnswer::CouldNotRead(reason),
    };
    let first = key.clone();
    for _ in 0..MAX_CHAIN_DEPTH {
        match cache.load(store, &key).await {
            ChainLoad::Rewrite(record) => {
                if record
                    .drops
                    .iter()
                    .any(|d| names_request(&d.request_id, request_id))
                {
                    return ChainAnswer::Applied;
                }
                if record.superseded_record_key.is_empty() {
                    return ChainAnswer::NotApplied(format!(
                        "the chain from {first} reaches raw L0 inputs at {key} without a rewrite \
                         that applied the request"
                    ));
                }
                key = record.superseded_record_key.clone();
            }
            ChainLoad::Compaction(_) => {
                return ChainAnswer::NotApplied(format!(
                    "the chain from {first} reaches compaction record {key} without a rewrite \
                     that applied the request"
                ));
            }
            ChainLoad::Missing => {
                return ChainAnswer::Unknown(format!(
                    "the chain from {first} is truncated: {key} is gone"
                ));
            }
            ChainLoad::Unreadable(reason) => return ChainAnswer::Unknown(reason),
            ChainLoad::CouldNotRead(reason) => return ChainAnswer::CouldNotRead(reason),
        }
    }
    ChainAnswer::Unknown(format!(
        "the chain from {first} is longer than {MAX_CHAIN_DEPTH} records"
    ))
}

/// Why a bucket's superseded set may miss something the request's rewrites
/// superseded.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Gap {
    /// Nothing bounds what is missing: every entry in the bucket that may
    /// hold the request's rows reads unknown, and the bucket gets one
    /// unknown of its own.
    Strict(String),
    /// Every listed record read and decoded, at least one rewrite applied
    /// the request, and the only records gone are at the old end of the
    /// applying rewrites' chains, below them, as the superseded-input sweep
    /// leaves a bucket after the protection horizon. Each entry is checked
    /// on its own: it clears when its chain reaches an applying rewrite.
    Truncated(String),
}

/// What the completion's buckets say the request's rewrites superseded.
#[derive(Debug, Default)]
struct Superseded {
    /// Each superseded object and the applying rewrite whose chain holds it.
    objects: HashMap<ObjectId, String>,
    applying_rewrites: u64,
    /// Buckets whose superseded set could not be enumerated in full, with the
    /// reason. Read only through [`Superseded::gap`].
    incomplete: BTreeMap<(u32, u32), String>,
    /// Buckets whose applying chains end at a record the sweep removed, and
    /// nothing else is short. Read only through [`Superseded::gap`].
    truncated: BTreeMap<(u32, u32), String>,
    /// Buckets whose every LIST page was read.
    listed: BTreeSet<(u32, u32)>,
    /// Set when the completion names no bucket: then nothing says where the
    /// request's rewrites are, and an empty `objects` is no evidence that
    /// they superseded nothing.
    unenumerable: bool,
    could_not_read: Vec<Finding>,
}

impl Superseded {
    /// Why `objects` may miss something the request's rewrites superseded in
    /// `bucket`: strict when the completion names no bucket, the bucket's set
    /// is incomplete, or its rewrite records were never listed; truncated when
    /// only the old end of its applying chains is gone. `None` only when the
    /// bucket was listed and its set enumerated in full.
    fn gap(&self, (shard, hour): (u32, u32)) -> Option<Gap> {
        if self.unenumerable {
            return Some(Gap::Strict(NO_COMPLETION_BUCKET_REASON.to_string()));
        }
        if let Some(reason) = self.incomplete.get(&(shard, hour)) {
            return Some(Gap::Strict(reason.clone()));
        }
        if !self.listed.contains(&(shard, hour)) {
            return Some(Gap::Strict(format!(
                "the completion does not name shard {shard} hour {hour}, so its rewrite records \
                 were not listed"
            )));
        }
        self.truncated
            .get(&(shard, hour))
            .map(|reason| Gap::Truncated(reason.clone()))
    }

    /// Mark `bucket`'s set incomplete; the first reason given is kept.
    fn mark_incomplete(&mut self, bucket: (u32, u32), reason: impl FnOnce() -> String) {
        self.incomplete.entry(bucket).or_insert_with(reason);
    }

    /// The buckets with a strict gap, each with its reason.
    fn incomplete_buckets(&self) -> impl Iterator<Item = ((u32, u32), String)> + '_ {
        self.incomplete
            .keys()
            .filter_map(|bucket| match self.gap(*bucket) {
                Some(Gap::Strict(reason)) => Some((*bucket, reason)),
                Some(Gap::Truncated(_)) | None => None,
            })
    }

    fn add_l0_inputs(
        &mut self,
        shard: u32,
        hour: u32,
        inputs: &[ravel_proto::commit::v1::CompactionInputIdentity],
        applying: &str,
    ) {
        for input in inputs {
            match Uuid::parse_str(&input.writer_id) {
                Ok(writer_id) => {
                    self.objects.insert(
                        ObjectId::L0 {
                            shard,
                            hour,
                            writer_id,
                            epoch: input.writer_epoch,
                            seq: input.writer_seq,
                        },
                        applying.to_string(),
                    );
                }
                Err(_) => {
                    self.mark_incomplete((shard, hour), || {
                        format!(
                            "a record on the chain of {applying} names input writer id {:?}, \
                             which is not a UUID",
                            input.writer_id
                        )
                    });
                }
            }
        }
    }

    fn add_l1_parts(
        &mut self,
        shard: u32,
        hour: u32,
        input_set_hash: &[u8],
        parts: &[ravel_proto::commit::v1::CompactionPart],
        applying: &str,
    ) {
        let Ok(input_set_hash) = <[u8; 32]>::try_from(input_set_hash) else {
            self.mark_incomplete((shard, hour), || {
                format!("a record on the chain of {applying} has a malformed input-set hash")
            });
            return;
        };
        for part in parts {
            self.objects.insert(
                ObjectId::L1 {
                    shard,
                    hour,
                    input_set_hash,
                    part_index: part.part_index,
                },
                applying.to_string(),
            );
        }
    }
}

/// Why every check that relies on the superseded set, or on finding the
/// request's rewrites, reads unknown when the completion names no bucket.
pub const NO_COMPLETION_BUCKET_REASON: &str =
    "the completion names no bucket, so what its rewrites superseded cannot be enumerated";

/// List each bucket the completion names, find the rewrite records there that
/// applied `request_id`, and collect what each superseded: its own inputs and,
/// down its `superseded_record_key` chain, every older record's parts and
/// inputs. A completion that names no bucket leaves the set unenumerable. A
/// bucket whose applying chains end at a record that is gone is truncated or
/// strict as [`old_end_truncation`] decides.
async fn gather_superseded(
    store: &dyn ObjectStoreBackend,
    cache: &mut RecordCache,
    tenant_hash: &TenantHash,
    signal: Signal,
    completion: &ErasureCompletion,
    request_id: Uuid,
) -> Superseded {
    let mut out = Superseded::default();
    let buckets: BTreeSet<(u32, u32)> = completion
        .bucket_drops
        .iter()
        .map(|d| (d.shard, d.ingest_hour_bucket))
        .collect();
    out.unenumerable = buckets.is_empty();
    for (shard, hour) in buckets {
        let prefix = match keys::commit_shard_hour_prefix(tenant_hash, signal, shard, hour) {
            Ok(prefix) => prefix,
            Err(err) => {
                out.mark_incomplete((shard, hour), || format!("cannot build its prefix: {err}"));
                continue;
            }
        };
        let listed = match list_all(store, &prefix).await {
            Ok(listed) => listed,
            Err(err) => {
                out.could_not_read
                    .push(Finding::unkeyed(format!("failed to list {prefix}: {err}")));
                out.mark_incomplete((shard, hour), || format!("{prefix} could not be listed"));
                continue;
            }
        };
        out.listed.insert((shard, hour));
        let mut present: Vec<(String, Box<RewriteRecord>)> = Vec::new();
        for meta in &listed {
            match keys::partition_bucket_entry(&meta.key) {
                Ok(keys::BucketEntry::RewriteRecord(_)) => {}
                Ok(_) => continue,
                Err(err) => {
                    out.mark_incomplete((shard, hour), || {
                        format!("{} has an unrecognized shape: {err}", meta.key)
                    });
                    continue;
                }
            }
            let record = match cache.load(store, &meta.key).await {
                ChainLoad::Rewrite(record) => record,
                ChainLoad::CouldNotRead(reason) => {
                    out.could_not_read
                        .push(Finding::keyed(meta.key.clone(), reason));
                    out.mark_incomplete((shard, hour), || {
                        format!("{} could not be read", meta.key)
                    });
                    continue;
                }
                ChainLoad::Missing => {
                    // Listed, then gone: a sweep removed it between the LIST
                    // and the GET.
                    out.mark_incomplete((shard, hour), || {
                        format!("{} was listed and then gone", meta.key)
                    });
                    continue;
                }
                ChainLoad::Unreadable(reason) => {
                    out.mark_incomplete((shard, hour), || reason);
                    continue;
                }
                ChainLoad::Compaction(_) => {
                    out.mark_incomplete((shard, hour), || {
                        format!("{} decoded as a compaction record", meta.key)
                    });
                    continue;
                }
            };
            present.push((meta.key.clone(), record));
        }
        let applies = |record: &RewriteRecord| {
            record
                .drops
                .iter()
                .any(|d| names_request(&d.request_id, request_id))
        };
        // Every key on an applying rewrite's chain, the rewrite included.
        let mut on_applying_chain: HashSet<String> = HashSet::new();
        // Each applying rewrite and the key gone at the old end of its chain.
        let mut ends: Vec<(String, Option<String>)> = Vec::new();
        for (applying_key, record) in present.iter().filter(|(_, r)| applies(r)) {
            on_applying_chain.insert(applying_key.clone());
            out.add_l0_inputs(shard, hour, &record.inputs, applying_key);
            let mut next = record.superseded_record_key.clone();
            let mut depth = 0usize;
            let mut gone = None;
            while !next.is_empty() {
                depth += 1;
                if depth > MAX_CHAIN_DEPTH {
                    out.mark_incomplete((shard, hour), || {
                        format!(
                            "the chain of {applying_key} is longer than {MAX_CHAIN_DEPTH} records"
                        )
                    });
                    break;
                }
                match cache.load(store, &next).await {
                    ChainLoad::Rewrite(older) => {
                        on_applying_chain.insert(next.clone());
                        out.add_l1_parts(
                            older.shard,
                            older.ingest_hour_bucket,
                            &older.input_set_hash,
                            &older.parts,
                            applying_key,
                        );
                        out.add_l0_inputs(
                            older.shard,
                            older.ingest_hour_bucket,
                            &older.inputs,
                            applying_key,
                        );
                        next = older.superseded_record_key.clone();
                    }
                    ChainLoad::Compaction(older) => {
                        on_applying_chain.insert(next.clone());
                        out.add_l1_parts(
                            older.shard,
                            older.ingest_hour_bucket,
                            &older.input_set_hash,
                            &older.parts,
                            applying_key,
                        );
                        out.add_l0_inputs(
                            older.shard,
                            older.ingest_hour_bucket,
                            &older.inputs,
                            applying_key,
                        );
                        next = older.superseded_record_key.clone();
                    }
                    ChainLoad::Missing => {
                        gone = Some(next.clone());
                        break;
                    }
                    ChainLoad::Unreadable(reason) => {
                        out.mark_incomplete((shard, hour), || reason);
                        break;
                    }
                    ChainLoad::CouldNotRead(reason) => {
                        out.could_not_read
                            .push(Finding::keyed(next.clone(), reason));
                        out.mark_incomplete((shard, hour), || format!("{next} could not be read"));
                        break;
                    }
                }
            }
            ends.push((applying_key.clone(), gone));
        }
        let applying = ends.len() as u64;
        if applying == 0 {
            out.mark_incomplete((shard, hour), || {
                format!(
                    "the completion names shard {shard} hour {hour}, but no rewrite record \
                     there applied the request"
                )
            });
        }
        out.applying_rewrites += applying;
        if let Some(reason) = old_end_truncation(
            store,
            cache,
            &present,
            &on_applying_chain,
            &ends,
            &mut out.could_not_read,
        )
        .await
        {
            match reason {
                Ok(truncated) => {
                    if !out.incomplete.contains_key(&(shard, hour)) {
                        out.truncated.insert((shard, hour), truncated);
                    }
                }
                Err(strict) => out.mark_incomplete((shard, hour), || strict),
            }
        }
    }
    out
}

/// Whether a bucket's applying chains end at a record that is gone, and if so
/// whether that is the sweep's old-end truncation (`Ok`, with the reason the
/// report gives) or a gap with no bound (`Err`). `None` when no applying
/// chain reached a record that is gone.
///
/// The superseded-input sweep deletes a chain's own records oldest first, and
/// a bucket's records form one chain, so after the sweep every applying
/// rewrite's chain ends at the same gone key and every other listed rewrite
/// record reaches an applying chain. Anything else means a record is gone
/// above an applying rewrite, where the sweep does not delete.
async fn old_end_truncation(
    store: &dyn ObjectStoreBackend,
    cache: &mut RecordCache,
    present: &[(String, Box<RewriteRecord>)],
    on_applying_chain: &HashSet<String>,
    ends: &[(String, Option<String>)],
    could_not_read: &mut Vec<Finding>,
) -> Option<Result<String, String>> {
    let (first_applying, gone) = ends
        .iter()
        .find_map(|(applying, gone)| gone.as_ref().map(|gone| (applying, gone)))?;
    for (applying, end) in ends {
        if end.as_ref() != Some(gone) {
            return Some(Err(format!(
                "the chain of {first_applying} ends at {gone}, which is gone, and the chain of \
                 {applying}, which also applied the request, does not reach it, so {gone} may \
                 sit above {applying}"
            )));
        }
    }
    for (key, record) in present {
        if on_applying_chain.contains(key) {
            continue;
        }
        let mut next = record.superseded_record_key.clone();
        let mut depth = 0usize;
        let reached = loop {
            if on_applying_chain.contains(&next) {
                break Ok(());
            }
            depth += 1;
            if next.is_empty() || depth > MAX_CHAIN_DEPTH {
                break Err(format!(
                    "{gone} is gone, and the chain of {key} does not reach a rewrite that \
                     applied the request, so a record between them may be gone"
                ));
            }
            match cache.load(store, &next).await {
                ChainLoad::Rewrite(older) => next = older.superseded_record_key.clone(),
                ChainLoad::Compaction(older) => next = older.superseded_record_key.clone(),
                ChainLoad::Missing => {
                    break Err(format!(
                        "{next}, on the chain of {key}, is gone above any rewrite that applied \
                         the request"
                    ));
                }
                ChainLoad::Unreadable(reason) => {
                    break Err(format!(
                        "{gone} is gone, and the chain of {key} cannot be followed: {reason}"
                    ));
                }
                ChainLoad::CouldNotRead(reason) => {
                    could_not_read.push(Finding::keyed(next.clone(), reason));
                    break Err(format!(
                        "{gone} is gone, and the chain of {key} cannot be followed: {next} \
                         could not be read"
                    ));
                }
            }
        };
        if let Err(reason) = reached {
            return Some(Err(reason));
        }
    }
    Some(Ok(format!(
        "the sweep removed {gone}, at the old end of the chain of {first_applying}, which \
         applied the request"
    )))
}

/// Check (a): read the `.done`, then the `.dreq`. Returns the check, the
/// completion when one decodes and names this request, and the request when
/// its `.dreq` decodes.
async fn verify_request_records(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
    request_id: Uuid,
) -> (
    RequestCheck,
    Option<ErasureCompletion>,
    Option<ErasureRequest>,
) {
    let mut check = RequestCheck {
        verdict: Verdict::Unknown,
        state: RequestRecordState::Absent,
        dreq_present: false,
        requested_unix_ns: None,
        completed_unix_ns: None,
        deferral_cause: None,
        completion_buckets: 0,
        window_start_ns: None,
        window_end_ns: None,
        findings: Findings::default(),
        notes: Vec::new(),
    };
    let (done_key, dreq_key) = match (
        keys::erasure_completion_key(tenant_hash, signal, request_id),
        keys::erasure_request_key(tenant_hash, signal, request_id),
    ) {
        (Ok(done), Ok(dreq)) => (done, dreq),
        (Err(err), _) | (_, Err(err)) => {
            check.state = RequestRecordState::Unreadable;
            check.findings.unknown.push(Finding::unkeyed(format!(
                "cannot build the request keys: {err}"
            )));
            check.verdict = check.findings.verdict();
            return (check, None, None);
        }
    };

    let mut completion = None;
    let mut done_state = RequestRecordState::Absent;
    match store.get(&done_key, GetRange::Full).await {
        Ok(got) => match erasure::decode_completion(&got.data) {
            Ok(record)
                if names_request(&record.request_id, request_id)
                    && record.tenant_hash.as_slice() == tenant_hash.0.as_slice()
                    && record.signal == ravel_commit::signal::to_proto(signal) as i32 =>
            {
                done_state = RequestRecordState::Completed;
                completion = Some(record);
            }
            Ok(_) => {
                done_state = RequestRecordState::Unreadable;
                check.findings.unknown.push(Finding::keyed(
                    done_key.clone(),
                    "the completion names another tenant, signal or request id than its key",
                ));
            }
            Err(err) => {
                done_state = RequestRecordState::Unreadable;
                check.findings.unknown.push(Finding::keyed(
                    done_key.clone(),
                    format!("the completion does not decode: {err}"),
                ));
            }
        },
        Err(StoreError::NotFound) => {}
        Err(err) => {
            check.state = RequestRecordState::CouldNotRead;
            check
                .findings
                .could_not_read
                .push(Finding::keyed(done_key, format!("failed to read: {err}")));
            check.verdict = check.findings.verdict();
            return (check, None, None);
        }
    }

    let mut request = None;
    let mut dreq_state = RequestRecordState::Absent;
    match store.get(&dreq_key, GetRange::Full).await {
        Ok(got) => match erasure::decode_request(&got.data) {
            Ok(record)
                if names_request(&record.request_id, request_id)
                    && record.tenant_hash.as_slice() == tenant_hash.0.as_slice()
                    && record.signal == ravel_commit::signal::to_proto(signal) as i32 =>
            {
                dreq_state = RequestRecordState::Pending;
                request = Some(record);
            }
            Ok(_) => {
                dreq_state = RequestRecordState::Unreadable;
                check.findings.unknown.push(Finding::keyed(
                    dreq_key.clone(),
                    "the request record names another tenant, signal or request id than its key",
                ));
            }
            Err(err) => {
                dreq_state = RequestRecordState::Unreadable;
                check.findings.unknown.push(Finding::keyed(
                    dreq_key.clone(),
                    format!("the request record does not decode: {err}"),
                ));
            }
        },
        Err(StoreError::NotFound) => {}
        Err(err) => {
            check.findings.could_not_read.push(Finding::keyed(
                dreq_key.clone(),
                format!("failed to read: {err}"),
            ));
        }
    }

    check.dreq_present = request.is_some();
    if let Some(record) = &request
        && (record.window_start_ns != 0 || record.window_end_ns != 0)
    {
        check.window_start_ns = Some(record.window_start_ns);
        check.window_end_ns = Some(record.window_end_ns);
    }

    match (&completion, done_state, dreq_state) {
        (Some(done), _, _) => {
            check.state = RequestRecordState::Completed;
            check.requested_unix_ns = Some(done.requested_unix_ns);
            check.completed_unix_ns = Some(done.completed_unix_ns);
            check.deferral_cause = Some(deferral_cause_name(done.deferral_cause));
            check.completion_buckets = done
                .bucket_drops
                .iter()
                .map(|d| (d.shard, d.ingest_hour_bucket))
                .collect::<BTreeSet<_>>()
                .len();
            if request.is_none() {
                check.notes.push(
                    "the .dreq is absent (it is removed some time after completion), so the \
                     event window is unknown and every in-scope object counts as overlapping it"
                        .to_string(),
                );
            }
            if done.requested_unix_ns <= 0 {
                check.notes.push(
                    "the completion carries no acknowledgement time, so every ingest hour counts \
                     as in scope"
                        .to_string(),
                );
            }
            if let Some(record) = &request
                && record.created_unix_ns != done.requested_unix_ns
            {
                check.findings.unknown.push(Finding::keyed(
                    dreq_key,
                    format!(
                        "the request was acknowledged at {} but the completion records {}",
                        record.created_unix_ns, done.requested_unix_ns
                    ),
                ));
            }
            check.verdict = check.findings.verdict();
        }
        (None, RequestRecordState::Absent, RequestRecordState::Pending) => {
            check.state = RequestRecordState::Pending;
            check.verdict = if check.findings.could_not_read.is_empty() {
                Verdict::Pending
            } else {
                Verdict::CouldNotRead
            };
        }
        (None, RequestRecordState::Absent, RequestRecordState::Absent)
            if check.findings.could_not_read.is_empty() =>
        {
            check.state = RequestRecordState::Absent;
            check.findings.unknown.push(Finding::unkeyed(
                "there is no .dreq and no .done for this request id",
            ));
            check.verdict = Verdict::Unknown;
        }
        (None, _, _) => {
            check.state = if check.findings.could_not_read.is_empty() {
                RequestRecordState::Unreadable
            } else {
                RequestRecordState::CouldNotRead
            };
            check.verdict = check.findings.verdict();
        }
    }
    (check, completion, request)
}

/// How a served-set resolve error reads in the report: a store fault other
/// than not-found could not read; anything else is no evidence.
fn catalog_error_finding(err: &ravel_catalog::CatalogError, findings: &mut Findings) {
    match err {
        ravel_catalog::CatalogError::Store(store_err)
            if !matches!(store_err, StoreError::NotFound) =>
        {
            findings.could_not_read.push(Finding::unkeyed(format!(
                "the served-set resolve failed: {err}"
            )));
        }
        _ => findings.unknown.push(Finding::unkeyed(format!(
            "the served-set resolve failed: {err}"
        ))),
    }
}

/// Whether an object whose stored event range is `[min_ns, max_ns]` lies wholly
/// outside `request`'s event window, so none of its rows can match. Overlap is
/// the rewrite's own rule, [`ravel_maintain::erasure_rewrite::bucket_may_overlap`]:
/// a zero bound is no limit on that side, and a window with both bounds zero
/// covers everything. Stored bounds of 0/0, or a min above the max, say
/// nothing about the rows, so such an object is never cleared here.
fn outside_window(min_ns: i64, max_ns: i64, request: &ErasureRequest) -> bool {
    if (min_ns == 0 && max_ns == 0) || min_ns > max_ns {
        return false;
    }
    !ravel_maintain::erasure_rewrite::bucket_may_overlap(min_ns, max_ns, request)
}

/// Check (b): resolve every ingest hour the way the server's query path does
/// (provisioning enforced) and clear each served object, or name it.
#[allow(clippy::too_many_arguments)]
async fn verify_served_set(
    store: &Arc<dyn ObjectStoreBackend>,
    cache: &mut RecordCache,
    tenant: &str,
    tenant_hash: &TenantHash,
    signal: Signal,
    request_id: Uuid,
    completion: &ErasureCompletion,
    request: Option<&ErasureRequest>,
    superseded: &Superseded,
    shards: Option<u32>,
    now_ns: i64,
) -> ServedSetCheck {
    let mut check = ServedSetCheck {
        verdict: Verdict::Unknown,
        shard_count: None,
        objects_checked: 0,
        rewritten: 0,
        after_request: 0,
        outside_window: 0,
        findings: Findings::default(),
    };
    // Every served object is first checked against the superseded set, so a
    // read that left that set short leaves this check short too.
    check
        .findings
        .could_not_read
        .extend(superseded.could_not_read.iter().cloned());
    let now_hour = u32::try_from(now_ns.div_euclid(VERIFY_NS_PER_HOUR)).unwrap_or(u32::MAX);
    let shard_count = match crate::maintain::resolve_shard_count(
        store.as_ref(),
        tenant_hash,
        tenant,
        signal,
        shards,
        now_hour,
    )
    .await
    {
        Ok(count) => count,
        Err(err) => {
            if err
                .downcast_ref::<crate::maintain::CompactTenantError>()
                .is_some()
            {
                check
                    .findings
                    .unknown
                    .push(Finding::unkeyed(format!("{err:#}")));
            } else {
                check
                    .findings
                    .could_not_read
                    .push(Finding::unkeyed(format!("{err:#}")));
            }
            check.verdict = check.findings.verdict();
            return check;
        }
    };
    check.shard_count = Some(shard_count);
    let config = ravel_catalog::CatalogConfig {
        shard_count,
        ..ravel_catalog::CatalogConfig::default()
    };
    let catalog = match crate::catalog::enforcing_catalog(Arc::clone(store), config) {
        Ok(catalog) => catalog,
        Err(err) => {
            catalog_error_finding(&err, &mut check.findings);
            check.verdict = check.findings.verdict();
            return check;
        }
    };
    let snapshot = match catalog
        .resolve_ingest_hours(
            tenant_hash,
            signal,
            0,
            u32::MAX,
            now_ns,
            &ravel_types::accounting::QueryAccounting::new(),
        )
        .await
    {
        Ok(snapshot) => snapshot,
        Err(err) => {
            catalog_error_finding(&err, &mut check.findings);
            check.verdict = check.findings.verdict();
            return check;
        }
    };

    let scope_end_ns = scope_end_ns(completion);
    let mut served_per_bucket: BTreeMap<(u32, u32), u64> = BTreeMap::new();
    for segment in &snapshot.segments {
        check.objects_checked += 1;
        let id = object_id_of_segment(segment);
        *served_per_bucket.entry(id.bucket()).or_default() += 1;
        if let Some(applying) = superseded.objects.get(&id) {
            check.findings.failed.push(Finding::keyed(
                segment.data_object_key.clone(),
                format!("served, but superseded on the chain of rewrite {applying}, which applied the request"),
            ));
            continue;
        }
        let hour_start_ns =
            i64::from(segment.ingest_hour_bucket).saturating_mul(VERIFY_NS_PER_HOUR);
        if scope_end_ns.is_some_and(|end| hour_start_ns > end) {
            check.after_request += 1;
            continue;
        }
        if request
            .is_some_and(|r| outside_window(segment.min_event_ts_ns, segment.max_event_ts_ns, r))
        {
            check.outside_window += 1;
            continue;
        }
        match &segment.level {
            ravel_catalog::SegmentLevel::L1 { input_set_hash, .. } => {
                match chain_answer(
                    store.as_ref(),
                    cache,
                    tenant_hash,
                    signal,
                    segment.shard,
                    segment.ingest_hour_bucket,
                    input_set_hash,
                    request_id,
                )
                .await
                {
                    // In a truncated bucket only records below the applying
                    // rewrites are gone, so a chain that reaches one holds
                    // nothing older than the rewrite.
                    ChainAnswer::Applied => match superseded.gap(id.bucket()) {
                        None | Some(Gap::Truncated(_)) => check.rewritten += 1,
                        Some(Gap::Strict(gap)) => {
                            check.findings.unknown.push(Finding::keyed(
                                segment.data_object_key.clone(),
                                format!(
                                    "an output of a rewrite chain that applied the request, but \
                                     {gap}, so whether a later rewrite that applied the request \
                                     superseded it is unknown"
                                ),
                            ));
                        }
                    },
                    ChainAnswer::NotApplied(reason) | ChainAnswer::Unknown(reason) => {
                        check.findings.unknown.push(Finding::keyed(
                            segment.data_object_key.clone(),
                            format!(
                                "in scope and its event range overlaps the request, but {reason}; \
                                 its rows cannot be ruled out without reading them"
                            ),
                        ));
                    }
                    ChainAnswer::CouldNotRead(reason) => {
                        check
                            .findings
                            .could_not_read
                            .push(Finding::keyed(segment.data_object_key.clone(), reason));
                    }
                }
            }
            ravel_catalog::SegmentLevel::L0 => {
                check.findings.unknown.push(Finding::keyed(
                    segment.data_object_key.clone(),
                    "an L0 object in scope whose event range overlaps the request and that no \
                     rewrite superseded; its rows cannot be ruled out without reading them",
                ));
            }
        }
    }
    // Every served object is first checked against the superseded set; with
    // no bucket named that set is empty for want of evidence, not by proof.
    if superseded.unenumerable && check.objects_checked > 0 {
        check.findings.unknown.push(Finding::unkeyed(format!(
            "{} served object(s) could not be checked against what the request's rewrites \
             superseded: {NO_COMPLETION_BUCKET_REASON}",
            check.objects_checked
        )));
    }
    for ((shard, hour), gap) in superseded.incomplete_buckets() {
        if let Some(served) = served_per_bucket.get(&(shard, hour)) {
            check.findings.unknown.push(Finding::unkeyed(format!(
                "shard {shard} hour {hour}: {served} served object(s) could not be checked \
                 against what the request's rewrites superseded there: {gap}"
            )));
        }
    }
    check.verdict = check.findings.verdict();
    check
}

/// The end of the request's scope: a bucket is in it when its hour opened no
/// later than the acknowledgement plus the skew allowance, the rule the
/// completion pass applies. `None` when the completion carries no
/// acknowledgement time, so every hour is in scope.
fn scope_end_ns(completion: &ErasureCompletion) -> Option<i64> {
    (completion.requested_unix_ns > 0).then(|| {
        completion
            .requested_unix_ns
            .saturating_add(CompactorConfig::default().clock_skew_allowance_ns)
    })
}

/// The shards HEAD speaks for: its recorded shard count and the highest
/// shard any entry it names sits in.
#[derive(Debug, Default)]
struct HeadShards {
    shard_count: u32,
    max_entry_shard: Option<u32>,
}

/// Why the shard count the served-set resolve ran with is too low, when
/// HEAD or the completion names a shard at or above it. A resolve over too
/// few shards never visits the rest, so its answer cannot verify.
fn shard_count_gap(used: u32, completion: &ErasureCompletion, head: &HeadShards) -> Option<String> {
    if let Some(shard) = completion
        .bucket_drops
        .iter()
        .map(|d| d.shard)
        .filter(|s| *s >= used)
        .max()
    {
        return Some(format!(
            "the resolve ran over {used} shard(s), but the completion names shard {shard}"
        ));
    }
    if head.shard_count > used {
        return Some(format!(
            "the resolve ran over {used} shard(s), but HEAD records a shard count of {}",
            head.shard_count
        ));
    }
    if let Some(shard) = head.max_entry_shard.filter(|s| *s >= used) {
        return Some(format!(
            "the resolve ran over {used} shard(s), but HEAD names an entry in shard {shard}"
        ));
    }
    None
}

/// Check (c): read HEAD and every part it names, and name each entry for an
/// object the request's rewrites superseded, or that sits in a bucket with a
/// [`Superseded::gap`] and holds rows the request may cover. Also returns
/// the shards HEAD speaks for, which the served-set check is cross-checked
/// against.
#[allow(clippy::too_many_arguments)]
async fn verify_head(
    store: &dyn ObjectStoreBackend,
    cache: &mut RecordCache,
    tenant_hash: &TenantHash,
    signal: Signal,
    request_id: Uuid,
    completion: &ErasureCompletion,
    request: Option<&ErasureRequest>,
    superseded: &Superseded,
) -> (HeadCheck, HeadShards) {
    let mut shards = HeadShards::default();
    let mut check = HeadCheck {
        verdict: Verdict::Unknown,
        head_present: None,
        parts_read: 0,
        entries_checked: 0,
        applying_rewrites: superseded.applying_rewrites,
        superseded_objects: superseded.objects.len() as u64,
        findings: Findings::default(),
    };
    if superseded.unenumerable {
        check
            .findings
            .unknown
            .push(Finding::unkeyed(NO_COMPLETION_BUCKET_REASON));
    }
    // Whether HEAD names something a bucket's rewrites superseded is unknown
    // wherever that bucket's set is short, whether HEAD exists or not.
    for ((shard, hour), gap) in superseded.incomplete_buckets() {
        check.findings.unknown.push(Finding::unkeyed(format!(
            "shard {shard} hour {hour}: what the request's rewrites superseded there cannot be \
             enumerated in full ({gap}), so whether HEAD names any of it is unknown"
        )));
    }
    check
        .findings
        .could_not_read
        .extend(superseded.could_not_read.iter().cloned());
    let head_key = crate::catalog::head_key(tenant_hash, signal);
    let head = match store.get(&head_key, GetRange::Full).await {
        Ok(got) => match ravel_catalog::decode_head(got.data.as_ref()) {
            Ok(head)
                if head.tenant_hash.as_slice() == tenant_hash.0.as_slice()
                    && ravel_commit::signal::from_proto(head.signal as i32) == Ok(signal) =>
            {
                head
            }
            Ok(_) => {
                check.head_present = Some(true);
                check.findings.unknown.push(Finding::keyed(
                    head_key,
                    "HEAD names another tenant or signal",
                ));
                check.verdict = check.findings.verdict();
                return (check, shards);
            }
            Err(err) => {
                check.head_present = Some(true);
                check.findings.unknown.push(Finding::keyed(
                    head_key,
                    format!("HEAD does not decode: {err}"),
                ));
                check.verdict = check.findings.verdict();
                return (check, shards);
            }
        },
        Err(StoreError::NotFound) => {
            // No entry to check; the gaps pushed above still stand.
            check.head_present = Some(false);
            check.verdict = check.findings.verdict();
            return (check, shards);
        }
        Err(err) => {
            check
                .findings
                .could_not_read
                .push(Finding::keyed(head_key, format!("failed to read: {err}")));
            check.verdict = check.findings.verdict();
            return (check, shards);
        }
    };
    check.head_present = Some(true);
    shards.shard_count = head.shard_count;

    let scope_end = scope_end_ns(completion);
    let limits = ravel_catalog::PartLimits {
        max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
    };
    for part_ref in &head.parts {
        let data = match store.get(&part_ref.key, GetRange::Full).await {
            Ok(got) => got.data,
            Err(StoreError::NotFound) => {
                check.findings.unknown.push(Finding::keyed(
                    part_ref.key.clone(),
                    "HEAD names this snapshot part, which is missing",
                ));
                continue;
            }
            Err(err) => {
                check.findings.could_not_read.push(Finding::keyed(
                    part_ref.key.clone(),
                    format!("failed to read: {err}"),
                ));
                continue;
            }
        };
        if blake3::hash(&data).as_bytes().as_slice() != part_ref.blake3.as_slice() {
            check.findings.unknown.push(Finding::keyed(
                part_ref.key.clone(),
                "the snapshot part's blake3 does not match HEAD's reference",
            ));
            continue;
        }
        let part = match ravel_catalog::decode_part_for_tenant(tenant_hash, &data, &limits) {
            Ok(part) => part,
            Err(err) => {
                check.findings.unknown.push(Finding::keyed(
                    part_ref.key.clone(),
                    format!("the snapshot part does not decode for this tenant: {err:?}"),
                ));
                continue;
            }
        };
        check.parts_read += 1;
        for entry in &part.entries {
            check.entries_checked += 1;
            shards.max_entry_shard = shards.max_entry_shard.max(Some(entry.shard));
            let Some(id) = object_id_of_entry(entry) else {
                check.findings.unknown.push(Finding::keyed(
                    part_ref.key.clone(),
                    format!(
                        "an entry at shard {} hour {} has identity fields a fold does not write",
                        entry.shard, entry.ingest_hour_bucket
                    ),
                ));
                continue;
            };
            if let Some(applying) = superseded.objects.get(&id) {
                check.findings.failed.push(Finding::keyed(
                    entry_display_key(tenant_hash, signal, &id, entry),
                    format!(
                        "HEAD part {} names it, but it is superseded on the chain of rewrite \
                         {applying}, which applied the request",
                        part_ref.key
                    ),
                ));
                continue;
            }
            let Some(gap) = superseded.gap(id.bucket()) else {
                continue;
            };
            // Where the set is short, what holds no row of the request
            // clears: an hour opened after the request, or an event range
            // outside its window.
            let hour_start_ns =
                i64::from(entry.ingest_hour_bucket).saturating_mul(VERIFY_NS_PER_HOUR);
            if scope_end.is_some_and(|end| hour_start_ns > end)
                || request.is_some_and(|r| {
                    outside_window(entry.min_event_ts_ns, entry.max_event_ts_ns, r)
                })
            {
                continue;
            }
            let (shard, hour) = id.bucket();
            let display_key = entry_display_key(tenant_hash, signal, &id, entry);
            let gap = match gap {
                Gap::Strict(gap) => gap,
                // Only records below the applying rewrites are gone: an entry
                // whose chain reaches one also clears.
                Gap::Truncated(gap) => {
                    let answer = match id {
                        ObjectId::L1 { input_set_hash, .. } => {
                            chain_answer(
                                store,
                                cache,
                                tenant_hash,
                                signal,
                                shard,
                                hour,
                                &input_set_hash,
                                request_id,
                            )
                            .await
                        }
                        ObjectId::L0 { .. } => ChainAnswer::NotApplied(
                            "it is an L0 object no applying rewrite on a listed chain superseded"
                                .to_string(),
                        ),
                    };
                    match answer {
                        ChainAnswer::Applied => continue,
                        ChainAnswer::NotApplied(why) | ChainAnswer::Unknown(why) => {
                            format!("{gap}, and {why}")
                        }
                        ChainAnswer::CouldNotRead(why) => {
                            check
                                .findings
                                .could_not_read
                                .push(Finding::keyed(display_key, why));
                            continue;
                        }
                    }
                }
            };
            check.findings.unknown.push(Finding::keyed(
                display_key,
                format!(
                    "HEAD part {} names it in shard {shard} hour {hour}, where {gap}; it is in \
                     the request's scope and its event range overlaps the request",
                    part_ref.key
                ),
            ));
        }
    }
    check.verdict = check.findings.verdict();
    (check, shards)
}

/// `erase verify`: report what HEAD and the served set establish today for one
/// erasure request (ADR-5060 decision 5.4). Reads only; writes nothing.
///
/// Reads, in order: the `.done` and the `.dreq`; when the request completed,
/// every LIST page of each bucket the completion names, each rewrite record
/// listed there and each older record down an applying rewrite's chain, and,
/// where every applying chain ends at the same record that is gone, down each
/// other listed rewrite record's chain; the
/// provisioning record and the resolve of every ingest hour up to now; the
/// records the checks' chain walks pass through; HEAD; and every snapshot
/// part HEAD names. Each compaction or rewrite record is read at most once.
pub async fn verify(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    signal: SignalArg,
    request_id: Uuid,
    shards: Option<u32>,
    now_ns: i64,
) -> VerifyReport {
    let tenant_hash = TenantId::new(tenant).hash();
    let sig = signal.to_signal();
    let (request_check, completion, request) =
        verify_request_records(store.as_ref(), &tenant_hash, sig, request_id).await;

    let not_run_served = ServedSetCheck {
        verdict: Verdict::NotRun,
        shard_count: None,
        objects_checked: 0,
        rewritten: 0,
        after_request: 0,
        outside_window: 0,
        findings: Findings::default(),
    };
    let not_run_head = HeadCheck {
        verdict: Verdict::NotRun,
        head_present: None,
        parts_read: 0,
        entries_checked: 0,
        applying_rewrites: 0,
        superseded_objects: 0,
        findings: Findings::default(),
    };

    let (served_set, head) = match &completion {
        Some(done) => {
            let mut cache = RecordCache::default();
            let superseded = gather_superseded(
                store.as_ref(),
                &mut cache,
                &tenant_hash,
                sig,
                done,
                request_id,
            )
            .await;
            let mut served_set = verify_served_set(
                &store,
                &mut cache,
                tenant,
                &tenant_hash,
                sig,
                request_id,
                done,
                request.as_ref(),
                &superseded,
                shards,
                now_ns,
            )
            .await;
            let (head, head_shards) = verify_head(
                store.as_ref(),
                &mut cache,
                &tenant_hash,
                sig,
                request_id,
                done,
                request.as_ref(),
                &superseded,
            )
            .await;
            if let Some(gap) = served_set
                .shard_count
                .and_then(|used| shard_count_gap(used, done, &head_shards))
            {
                served_set.findings.unknown.push(Finding::unkeyed(gap));
                served_set.verdict = served_set.findings.verdict();
            }
            (served_set, head)
        }
        None => (not_run_served, not_run_head),
    };

    let verdict = overall_verdict(request_check.verdict, served_set.verdict, head.verdict);
    VerifyReport {
        tenant: tenant.to_string(),
        signal: signal_name(signal),
        request_id: request_id.to_string(),
        verdict,
        exit_code: verdict.exit_code(),
        request: request_check,
        served_set,
        head,
    }
}

/// Pending on the request decides alone, and so does could-not-read when the
/// other two checks did not run; otherwise failed beats could-not-read, which
/// beats unknown, and verified needs all three.
fn overall_verdict(request: Verdict, served_set: Verdict, head: Verdict) -> Verdict {
    let others_ran = served_set != Verdict::NotRun || head != Verdict::NotRun;
    match request {
        Verdict::Pending => return Verdict::Pending,
        Verdict::CouldNotRead if !others_ran => return Verdict::CouldNotRead,
        _ => {}
    }
    let all = [request, served_set, head];
    if all.contains(&Verdict::Failed) {
        Verdict::Failed
    } else if all.contains(&Verdict::CouldNotRead) {
        Verdict::CouldNotRead
    } else if all.iter().all(|v| *v == Verdict::Verified) {
        Verdict::Verified
    } else {
        Verdict::Unknown
    }
}

/// The scope line every `erase verify` text report ends with.
pub const VERIFY_SCOPE_NOTE: &str = "verified means the served set and HEAD agree with the \
     completion; it does not mean the bucket is clean (superseded inputs stay until the \
     superseded-input sweep, and noncurrent versions remain), and copies outside it (backups, a \
     copied or restored bucket) are not checked";

fn write_findings(out: &mut impl Write, findings: &Findings) -> std::io::Result<()> {
    for (label, list) in [
        ("FAILED", &findings.failed),
        ("COULD NOT READ", &findings.could_not_read),
        ("UNKNOWN", &findings.unknown),
    ] {
        for finding in list {
            match &finding.key {
                Some(key) => writeln!(out, "    {label} {key}: {}", finding.reason)?,
                None => writeln!(out, "    {label}: {}", finding.reason)?,
            }
        }
    }
    Ok(())
}

/// Write `report` as `erase verify` prints it: the text form, or with `json`
/// one JSON document.
pub fn write_verify_report(
    out: &mut impl Write,
    report: &VerifyReport,
    json: bool,
) -> anyhow::Result<()> {
    if json {
        serde_json::to_writer_pretty(&mut *out, report)?;
        writeln!(out)?;
        return Ok(());
    }
    writeln!(
        out,
        "erase verify {} (tenant {} signal {}): {}",
        report.request_id,
        report.tenant,
        report.signal,
        report.verdict.label().to_uppercase()
    )?;
    let request = &report.request;
    let bound = |ns: i64| {
        if ns == 0 {
            "unbounded".to_string()
        } else {
            ns.to_string()
        }
    };
    let window = match (request.window_start_ns, request.window_end_ns) {
        (Some(start), Some(end)) => format!("[{}, {})", bound(start), bound(end)),
        _ if request.dreq_present => "none (whole retained history)".to_string(),
        _ => "unknown (.dreq absent)".to_string(),
    };
    writeln!(
        out,
        "  request: {} (state {:?}; requested_unix_ns {}; completed_unix_ns {}; deferral cause {}; \
         {} completion bucket(s); event window {window})",
        request.verdict.label(),
        request.state,
        request
            .requested_unix_ns
            .map_or_else(|| "-".to_string(), |v| v.to_string()),
        request
            .completed_unix_ns
            .map_or_else(|| "-".to_string(), |v| v.to_string()),
        request.deferral_cause.as_deref().unwrap_or("-"),
        request.completion_buckets,
    )?;
    for note in &request.notes {
        writeln!(out, "    note: {note}")?;
    }
    write_findings(out, &request.findings)?;
    let served = &report.served_set;
    writeln!(
        out,
        "  served set: {} ({} object(s) checked: {} rewritten for the request, {} ingested after \
         it, {} outside its event window; shard count {})",
        served.verdict.label(),
        served.objects_checked,
        served.rewritten,
        served.after_request,
        served.outside_window,
        served
            .shard_count
            .map_or_else(|| "-".to_string(), |v| v.to_string()),
    )?;
    write_findings(out, &served.findings)?;
    let head = &report.head;
    let present = match head.head_present {
        Some(true) => "present",
        Some(false) => "absent",
        None => "-",
    };
    writeln!(
        out,
        "  head: {} (HEAD {present}; {} part(s) read, {} entr(ies) checked against {} superseded \
         object(s) of {} applying rewrite(s))",
        head.verdict.label(),
        head.parts_read,
        head.entries_checked,
        head.superseded_objects,
        head.applying_rewrites,
    )?;
    write_findings(out, &head.findings)?;
    writeln!(out, "  {VERIFY_SCOPE_NOTE}")?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::commit::v1::ErasureBucketDrop;

    fn store() -> Arc<dyn ObjectStoreBackend> {
        Arc::new(MemoryStore::new())
    }

    /// `submit` writes a well-formed `.dreq` at the reconstruct-verified key,
    /// and a retry of the same request id is idempotent: the second put reports
    /// AlreadyPresent and leaves the first writer's bytes intact
    /// (CreateIfAbsent semantics, ADR-0064 decision 1).
    #[tokio::test]
    async fn submit_writes_well_formed_dreq_and_is_idempotent() {
        let store = store();
        let tenant = "acme";
        let tenant_hash = TenantId::new(tenant).hash();
        let id = Uuid::from_u128(42);
        let matchers = vec![("user_id".to_string(), "u123".to_string())];

        let out = submit(
            store.clone(),
            tenant,
            SignalArg::Metrics,
            matchers.clone(),
            0,
            0,
            "dsar-4711".to_string(),
            id,
            1_700_000_000_000_000_000,
        )
        .await
        .expect("submit succeeds");
        assert_eq!(out, SubmitOutcome::Created);

        let key = keys::erasure_request_key(&tenant_hash, Signal::Metrics, id).expect("key");
        let got = store
            .get(&key, GetRange::Full)
            .await
            .expect("the .dreq must be present at the erasure request key");
        let decoded = erasure::decode_request(&got.data).expect("well-formed .dreq");
        assert_eq!(decoded.request_id, id.to_string());
        assert_eq!(decoded.predicate.len(), 1);
        assert_eq!(decoded.predicate[0].key, "user_id");
        assert_eq!(decoded.predicate[0].value, "u123");
        assert_eq!(decoded.reason, "dsar-4711");
        // The object landed at the key its own identity fields reconstruct to
        // (ADR-0010 §7 discipline), not merely at some key.
        keys::verify_erasure_request_key(&decoded, &key)
            .expect("stored key matches the record's own identity");

        // Idempotent retry with the *real* production shape: same id, same
        // predicate and window, but a later `now_ns` (main.rs passes a fresh
        // now_ns() per invocation). The two encodings therefore differ in
        // `created_unix_ns` and are NOT byte-identical, yet the retry must
        // still be recognized as idempotent by comparing erasure-defining
        // fields, report AlreadyPresent, and leave the first writer's bytes
        // (with the original timestamp) intact.
        let first_bytes = got.data.clone();
        let out2 = submit(
            store.clone(),
            tenant,
            SignalArg::Metrics,
            matchers,
            0,
            0,
            "dsar-4711".to_string(),
            id,
            1_700_000_000_000_000_042,
        )
        .await
        .expect("retry succeeds");
        assert_eq!(out2, SubmitOutcome::AlreadyPresent);
        let got2 = store
            .get(&key, GetRange::Full)
            .await
            .expect("still present");
        assert_eq!(
            first_bytes, got2.data,
            "CreateIfAbsent must leave the first writer's bytes intact on retry"
        );
    }

    /// A retry that reuses a `request_id` but changes the erasure-defining
    /// predicate must be rejected, not silently reported as an idempotent
    /// AlreadyPresent. request_id is operator-chosen (a DSAR ticket id), the
    /// payload is PII-bearing, and a false "already erased" signal starts a
    /// GDPR clock on data never erased for the corrected matcher, so the second
    /// submit returns [`SubmitError::ConflictingRequest`] and the original
    /// record is left untouched.
    #[tokio::test]
    async fn submit_rejects_conflicting_request_id_with_different_predicate() {
        let store = store();
        let tenant = "acme";
        let tenant_hash = TenantId::new(tenant).hash();
        let id = Uuid::from_u128(4711);

        submit(
            store.clone(),
            tenant,
            SignalArg::Metrics,
            vec![("user_id".to_string(), "u123".to_string())],
            0,
            0,
            "dsar-4711".to_string(),
            id,
            1_700_000_000_000_000_000,
        )
        .await
        .expect("first submit succeeds");

        let key = keys::erasure_request_key(&tenant_hash, Signal::Metrics, id).expect("key");
        let first_bytes = store
            .get(&key, GetRange::Full)
            .await
            .expect("first .dreq present")
            .data;

        // Same request_id, DIFFERENT subject: this is a distinct erasure that
        // happens to reuse the id, not a retry.
        let err = submit(
            store.clone(),
            tenant,
            SignalArg::Metrics,
            vec![("user_id".to_string(), "u999".to_string())],
            0,
            0,
            "dsar-4711".to_string(),
            id,
            1_700_000_000_000_000_099,
        )
        .await
        .expect_err("a conflicting request under the same id must be rejected");
        assert!(
            matches!(
                err.downcast_ref::<SubmitError>(),
                Some(SubmitError::ConflictingRequest { request_id }) if *request_id == id
            ),
            "expected SubmitError::ConflictingRequest, got: {err}"
        );

        // The original record is untouched: the second (conflicting) subject
        // was never recorded.
        let after = store
            .get(&key, GetRange::Full)
            .await
            .expect("original .dreq still present")
            .data;
        assert_eq!(
            first_bytes, after,
            "a rejected conflicting submit must not overwrite the original request"
        );
        let decoded = erasure::decode_request(&after).expect("well-formed .dreq");
        assert_eq!(decoded.predicate[0].value, "u123");

        // A window-only difference (same matchers) is equally a conflict.
        let err = submit(
            store.clone(),
            tenant,
            SignalArg::Metrics,
            vec![("user_id".to_string(), "u123".to_string())],
            1,
            1_000,
            "dsar-4711".to_string(),
            id,
            1_700_000_000_000_000_100,
        )
        .await
        .expect_err("a differing window under the same id must be rejected");
        assert!(
            matches!(
                err.downcast_ref::<SubmitError>(),
                Some(SubmitError::ConflictingRequest { .. })
            ),
            "expected SubmitError::ConflictingRequest for a window change, got: {err}"
        );
    }

    /// An empty predicate matches every record; submit must refuse it (writing
    /// nothing) rather than issue a catastrophic all-records erasure.
    #[tokio::test]
    async fn submit_refuses_empty_predicate() {
        let store = store();
        let err = submit(
            store.clone(),
            "acme",
            SignalArg::Metrics,
            vec![],
            0,
            0,
            String::new(),
            Uuid::from_u128(1),
            0,
        )
        .await
        .expect_err("an empty predicate must be refused");
        assert!(
            err.to_string().contains("malformed erasure request"),
            "unexpected error: {err}"
        );
        let key = keys::erasure_request_key(
            &TenantId::new("acme").hash(),
            Signal::Metrics,
            Uuid::from_u128(1),
        )
        .expect("key");
        assert!(
            matches!(
                store.get(&key, GetRange::Full).await,
                Err(StoreError::NotFound)
            ),
            "a refused submit must write nothing"
        );
    }

    /// `request_state` distinguishes pending (a `.dreq`, no `.done`), completed
    /// (a `.done` exists), and unknown (neither), and a `.done` wins over a
    /// still-present `.dreq` (the pre-removal window, §5).
    #[tokio::test]
    async fn status_distinguishes_pending_done_and_unknown() {
        let store = store();
        let tenant = "acme";
        let tenant_hash = TenantId::new(tenant).hash();

        // Unknown: nothing submitted.
        let unknown = request_state(
            store.as_ref(),
            &tenant_hash,
            Signal::Metrics,
            Uuid::from_u128(999),
        )
        .await
        .expect("state read");
        assert!(matches!(unknown, RequestState::Unknown));

        // Pending: a submitted request with no completion.
        let pending_id = Uuid::from_u128(1);
        submit(
            store.clone(),
            tenant,
            SignalArg::Metrics,
            vec![("user_id".to_string(), "u1".to_string())],
            0,
            0,
            String::new(),
            pending_id,
            1,
        )
        .await
        .expect("submit pending");
        let pending = request_state(store.as_ref(), &tenant_hash, Signal::Metrics, pending_id)
            .await
            .expect("state read");
        assert!(matches!(pending, RequestState::Pending(_)));
        // Exercise the CLI print path for a single id too.
        status(store.clone(), tenant, SignalArg::Metrics, Some(pending_id))
            .await
            .expect("status runs");

        // Completed: a `.done` present, carrying per-bucket dropped counts.
        let done_id = Uuid::from_u128(2);
        let completion = ErasureCompletion {
            format_version: erasure::FORMAT_VERSION,
            tenant_hash: tenant_hash.0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: done_id.to_string(),
            predicate_hash: vec![0x11; 32],
            bucket_drops: vec![ErasureBucketDrop {
                signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
                shard: 3,
                ingest_hour_bucket: 100,
                dropped_count: 7,
            }],
            requested_unix_ns: 1,
            completed_unix_ns: 2,
            deferral_cause: 0,
        };
        let done_key =
            keys::erasure_completion_key(&tenant_hash, Signal::Metrics, done_id).expect("key");
        store
            .put(
                &done_key,
                erasure::encode_completion(&completion),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("write .done");
        let done = request_state(store.as_ref(), &tenant_hash, Signal::Metrics, done_id)
            .await
            .expect("state read");
        match done {
            RequestState::Done(c) => {
                assert_eq!(c.request_id, done_id.to_string());
                assert_eq!(c.bucket_drops.len(), 1);
                assert_eq!(c.bucket_drops[0].dropped_count, 7);
            }
            other => panic!("expected Done, got {other:?}"),
        }

        // A `.done` wins even when a `.dreq` is still present for the same id.
        let dreq_key =
            keys::erasure_request_key(&tenant_hash, Signal::Metrics, done_id).expect("key");
        let request = ErasureRequest {
            format_version: erasure::FORMAT_VERSION,
            tenant_hash: tenant_hash.0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: done_id.to_string(),
            created_unix_ns: 1,
            predicate: vec![ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: "u2".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        };
        store
            .put(
                &dreq_key,
                erasure::encode_request(&request),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("write .dreq alongside .done");
        let still_done = request_state(store.as_ref(), &tenant_hash, Signal::Metrics, done_id)
            .await
            .expect("state read");
        assert!(
            matches!(still_done, RequestState::Done(_)),
            "a completion must win over a still-present request"
        );

        // The list mode surfaces both the pending and the completed request.
        status(store.clone(), tenant, SignalArg::Metrics, None)
            .await
            .expect("status list runs");
    }

    #[test]
    fn parse_matcher_splits_on_first_equals_and_requires_a_key() {
        assert_eq!(
            parse_matcher("user_id=u123").expect("ok"),
            ("user_id".to_string(), "u123".to_string())
        );
        // A value may itself contain '='.
        assert_eq!(
            parse_matcher("k=a=b").expect("ok"),
            ("k".to_string(), "a=b".to_string())
        );
        assert!(parse_matcher("=novalue").is_err(), "empty key rejected");
        assert!(parse_matcher("nokey").is_err(), "missing '=' rejected");
    }
}

/// `erase submit` under an IPCrypt policy (ADR-2993 decision 8).
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod ipcrypt_tests {
    use super::*;
    use crate::ipcrypt::{IpcryptPolicy, sanitize_rule_key};
    use ravel_ipcrypt::marker::{IPCRYPT_POLICY_KEY, check_marker};
    use ravel_ipcrypt::policy::{Variant, parse_policy_file};
    use ravel_ipcrypt::render::RenderOutcome;
    use ravel_ipcrypt::rules::EpochKey;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule as FaultRule, ScriptedFault,
    };
    use ravel_object_store::memory::MemoryStore;

    const TENANT: &str = "acme";
    const DEPLOYMENT_KEY: [u8; 32] = [0x5a; 32];
    const NOW_NS: i64 = 1_700_000_000_000_000_000;
    const CLIENT: &str = "198.51.100.101";
    const HOST: &str = "198.51.100.102";

    /// `client.ip` at epoch 2 with epoch 1 retired, `host.ip` at epoch 3 with
    /// epoch 1 retired.
    const TWO_EPOCH_POLICY: &str = r#"
[[defaults.rules]]
key = "client.ip"
variant = "deterministic"
epoch = 2
retired_epochs = [1]

[[defaults.rules]]
key = "host.ip"
variant = "prefix"
epoch = 3
retired_epochs = [1]
"#;

    /// Five epochs on each of two rules: 25 requests for both matchers.
    const FIVE_EPOCH_POLICY: &str = r#"
[[defaults.rules]]
key = "client.ip"
variant = "deterministic"
epoch = 5
retired_epochs = [1, 2, 3, 4]

[[defaults.rules]]
key = "host.ip"
variant = "prefix"
epoch = 5
retired_epochs = [1, 2, 3, 4]
"#;

    fn policy(text: &str) -> IpcryptPolicy {
        let file = parse_policy_file(text, sanitize_rule_key).expect("policy parses");
        IpcryptPolicy::new(file, Some(&DEPLOYMENT_KEY)).expect("policy loads")
    }

    /// `value` under `variant` and `epoch`, derived from the deployment key
    /// directly rather than through the rules the submit resolved.
    fn ciphertext(variant: Variant, epoch: u32, value: &str) -> String {
        let key = EpochKey::new(
            &DEPLOYMENT_KEY,
            &TenantId::new(TENANT).hash(),
            variant,
            epoch,
        )
        .expect("key derives");
        let (encrypted, outcome) = key.encrypt(value);
        assert_eq!(outcome, RenderOutcome::Encrypted);
        encrypted
    }

    fn matcher(key: &str, value: &str) -> (String, String) {
        (key.to_string(), value.to_string())
    }

    /// A store whose marker carries `policy`'s fingerprint, as ingest under
    /// that policy left it.
    async fn store_with_marker(policy: &IpcryptPolicy) -> Arc<dyn ObjectStoreBackend> {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        check_marker(store.as_ref(), policy.fingerprint())
            .await
            .expect("seed marker");
        store
    }

    async fn stored_marker(store: &dyn ObjectStoreBackend) -> Option<[u8; 32]> {
        ravel_ipcrypt::marker::read_marker(store)
            .await
            .expect("read marker")
            .map(|(marker, _)| marker.fingerprint)
    }

    async fn submit_logs(
        store: &Arc<dyn ObjectStoreBackend>,
        policy: &IpcryptPolicy,
        matchers: Vec<(String, String)>,
        base: Uuid,
    ) -> anyhow::Result<IpcryptSubmitReport> {
        submit_with_ipcrypt(
            Arc::clone(store),
            policy,
            TENANT,
            SignalArg::Logs,
            matchers,
            Vec::new(),
            0,
            0,
            "dsar-1".to_string(),
            base,
            NOW_NS,
            &[],
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .await
    }

    /// A submit with plaintext matchers, returning the result with what was
    /// written to the output and to the warnings.
    async fn submit_plaintext(
        store: &Arc<dyn ObjectStoreBackend>,
        policy: &IpcryptPolicy,
        signal: SignalArg,
        matchers: Vec<(String, String)>,
        plaintext: Vec<(String, String)>,
        base: Uuid,
    ) -> (anyhow::Result<IpcryptSubmitReport>, String, String) {
        let mut out = Vec::new();
        let mut warnings = Vec::new();
        let result = submit_with_ipcrypt(
            Arc::clone(store),
            policy,
            TENANT,
            signal,
            matchers,
            plaintext,
            0,
            0,
            "dsar-1".to_string(),
            base,
            NOW_NS,
            &[],
            &mut out,
            &mut warnings,
        )
        .await;
        (
            result,
            String::from_utf8(out).expect("utf-8"),
            String::from_utf8(warnings).expect("utf-8"),
        )
    }

    /// The stored `.dreq` for `id`, decoded.
    async fn stored_request(
        store: &Arc<dyn ObjectStoreBackend>,
        signal: Signal,
        id: Uuid,
    ) -> ErasureRequest {
        let key = keys::erasure_request_key(&TenantId::new(TENANT).hash(), signal, id)
            .expect("request key");
        let got = store.get(&key, GetRange::Full).await.expect(".dreq stored");
        erasure::decode_request(&got.data).expect("well-formed .dreq")
    }

    fn predicate(request: &ErasureRequest) -> Vec<(String, String)> {
        request
            .predicate
            .iter()
            .map(|m| (m.key.clone(), m.value.clone()))
            .collect()
    }

    async fn request_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
        list_all(store, "")
            .await
            .expect("list")
            .into_iter()
            .map(|o| o.key)
            .filter(|k| k.contains("/del/"))
            .collect()
    }

    #[tokio::test]
    async fn one_request_per_epoch_with_derived_ids_and_each_epochs_ciphertext() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(7);
        let report = submit_logs(&store, &policy, vec![matcher("client.ip", CLIENT)], base)
            .await
            .expect("submit");

        assert_eq!(report.base_id, base);
        assert_eq!(report.requests.len(), 2);
        assert_eq!((report.created, report.already_present), (2, 0));
        for ((plan, outcome), epoch) in report.requests.iter().zip([2u32, 1]) {
            assert_eq!(*outcome, SubmitOutcome::Created);
            let expected_epochs = vec![EncryptedMatcher {
                key: "client.ip".to_string(),
                rule_key: "client.ip".to_string(),
                epoch,
            }];
            assert_eq!(plan.epochs, expected_epochs);
            assert_eq!(plan.request_id, derived_request_id(base, &expected_epochs));
            assert_ne!(plan.request_id, base);
            let stored = stored_request(&store, Signal::Logs, plan.request_id).await;
            assert_eq!(
                predicate(&stored),
                vec![matcher(
                    "client.ip",
                    &ciphertext(Variant::Deterministic, epoch, CLIENT)
                )],
                "epoch {epoch}"
            );
        }
        assert_ne!(
            report.requests[0].0.request_id,
            report.requests[1].0.request_id
        );
        assert_eq!(request_keys(store.as_ref()).await.len(), 2);
    }

    #[tokio::test]
    async fn two_encrypted_matchers_with_two_epochs_each_give_four_requests() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(8);
        let report = submit_logs(
            &store,
            &policy,
            vec![
                matcher("client.ip", CLIENT),
                matcher("service.name", "api"),
                matcher("host.ip", HOST),
            ],
            base,
        )
        .await
        .expect("submit");

        assert_eq!(report.requests.len(), 4);
        assert_eq!(report.created, 4);
        let mut seen = HashSet::new();
        for (client_epoch, host_epoch) in [(2u32, 3u32), (2, 1), (1, 3), (1, 1)] {
            let want = vec![
                matcher(
                    "client.ip",
                    &ciphertext(Variant::Deterministic, client_epoch, CLIENT),
                ),
                matcher("service.name", "api"),
                matcher("host.ip", &ciphertext(Variant::Prefix, host_epoch, HOST)),
            ];
            let (plan, _) = report
                .requests
                .iter()
                .find(|(plan, _)| plan.matchers == want)
                .unwrap_or_else(|| panic!("no request for epochs {client_epoch}/{host_epoch}"));
            let stored = stored_request(&store, Signal::Logs, plan.request_id).await;
            assert_eq!(predicate(&stored), want);
            assert!(seen.insert(plan.request_id));
        }
        assert_eq!(request_keys(store.as_ref()).await.len(), 4);
    }

    #[tokio::test]
    async fn more_than_sixteen_requests_is_refused_before_any_write() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let policy = policy(FIVE_EPOCH_POLICY);
        let err = submit_logs(
            &store,
            &policy,
            vec![matcher("client.ip", CLIENT), matcher("host.ip", HOST)],
            Uuid::from_u128(9),
        )
        .await
        .expect_err("25 requests must be refused");
        let message = format!("{err:#}");
        assert!(message.contains("25 requests, more than 16"), "{message}");
        assert!(
            message
                .contains("rule \"client.ip\" (matcher \"client.ip\") has epochs [5, 1, 2, 3, 4]"),
            "{message}"
        );
        assert!(message.contains("rule \"host.ip\""), "{message}");
        let all = list_all(store.as_ref(), "").await.expect("list");
        assert!(
            all.is_empty(),
            "a refused plan writes nothing: {:?}",
            all.iter().map(|o| o.key.as_str()).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn a_retry_with_the_same_base_id_resubmits_the_same_requests() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(10);
        let matchers = vec![matcher("client.ip", CLIENT), matcher("host.ip", HOST)];
        let first = submit_logs(&store, &policy, matchers.clone(), base)
            .await
            .expect("first submit");
        let mut out = Vec::new();
        let retry = submit_with_ipcrypt(
            Arc::clone(&store),
            &policy,
            TENANT,
            SignalArg::Logs,
            matchers,
            Vec::new(),
            0,
            0,
            "dsar-1".to_string(),
            base,
            NOW_NS,
            &[],
            &mut out,
            &mut Vec::new(),
        )
        .await
        .expect("a retry is not a conflict");
        let ids = |report: &IpcryptSubmitReport| -> Vec<Uuid> {
            report.requests.iter().map(|(p, _)| p.request_id).collect()
        };
        assert_eq!(ids(&first), ids(&retry));
        assert_eq!((retry.created, retry.already_present), (0, 4));
        assert_eq!(request_keys(store.as_ref()).await.len(), 4);

        let out = String::from_utf8(out).expect("utf-8");
        assert!(
            out.contains(&format!(
                "erasure base request id {base} (nothing is stored under it; erase status \
                 takes each id below):\n"
            )),
            "{out}"
        );
        for id in ids(&retry) {
            assert!(out.contains(&format!("  {id} (client.ip epoch ")), "{out}");
            assert!(
                out.contains(&format!(
                    "    ravel-cli erase status --tenant acme --signal logs --request-id {id}\n"
                )),
                "{out}"
            );
        }
        assert!(
            !out.contains(&format!("--request-id {base}\n")),
            "the base id has no status: {out}"
        );
        assert!(
            out.ends_with("4 erasure requests: 0 created, 4 already present\n"),
            "{out}"
        );
    }

    #[tokio::test]
    async fn a_single_request_keeps_the_base_id() {
        let policy =
            policy("[[defaults.rules]]\nkey = \"client.ip\"\nvariant = \"deterministic\"\n");
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(11);
        let report = submit_logs(&store, &policy, vec![matcher("client.ip", CLIENT)], base)
            .await
            .expect("submit");
        assert_eq!(report.requests.len(), 1);
        assert_eq!(report.requests[0].0.request_id, base);
        let stored = stored_request(&store, Signal::Logs, base).await;
        assert_eq!(
            predicate(&stored),
            vec![matcher(
                "client.ip",
                &ciphertext(Variant::Deterministic, 1, CLIENT)
            )]
        );
    }

    /// A metric matcher names the label as stored; the rule is found through
    /// the sanitized key and the key itself is submitted as written.
    #[tokio::test]
    async fn a_metric_matcher_is_ruled_through_its_sanitized_label_name() {
        let policy =
            policy("[[defaults.rules]]\nkey = \"client.ip\"\nvariant = \"deterministic\"\n");
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(12);
        submit_with_ipcrypt(
            Arc::clone(&store),
            &policy,
            TENANT,
            SignalArg::Metrics,
            vec![matcher("client_ip", CLIENT)],
            Vec::new(),
            0,
            0,
            String::new(),
            base,
            NOW_NS,
            &[],
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .await
        .expect("submit");
        let stored = stored_request(&store, Signal::Metrics, base).await;
        assert_eq!(
            predicate(&stored),
            vec![matcher(
                "client_ip",
                &ciphertext(Variant::Deterministic, 1, CLIENT)
            )]
        );

        // A label stored as sent over Remote Write keeps its dotted name in
        // the matcher, and the same rule encrypts its value.
        let dotted = Uuid::from_u128(14);
        submit_with_ipcrypt(
            Arc::clone(&store),
            &policy,
            TENANT,
            SignalArg::Metrics,
            vec![matcher("client.ip", CLIENT)],
            Vec::new(),
            0,
            0,
            String::new(),
            dotted,
            NOW_NS,
            &[],
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .await
        .expect("submit");
        let stored = stored_request(&store, Signal::Metrics, dotted).await;
        assert_eq!(
            predicate(&stored),
            vec![matcher(
                "client.ip",
                &ciphertext(Variant::Deterministic, 1, CLIENT)
            )]
        );
    }

    #[tokio::test]
    async fn a_value_that_is_not_an_address_is_submitted_unchanged() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let policy = policy(TWO_EPOCH_POLICY);
        let base = Uuid::from_u128(13);
        let report = submit_logs(&store, &policy, vec![matcher("client.ip", "unknown")], base)
            .await
            .expect("submit");
        assert_eq!(report.requests.len(), 1);
        assert!(report.requests[0].0.epochs.is_empty());
        let stored = stored_request(&store, Signal::Logs, base).await;
        assert_eq!(predicate(&stored), vec![matcher("client.ip", "unknown")]);
        assert_eq!(stored_marker(store.as_ref()).await, None);
    }

    /// No marker and only matchers on keys with no rule: nothing would be
    /// encrypted, so the request is submitted as written and no marker is
    /// created.
    #[tokio::test]
    async fn plaintext_matchers_without_a_marker_submit_and_create_no_marker() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let policy = policy(TWO_EPOCH_POLICY);
        let base = Uuid::from_u128(18);
        let matchers = vec![matcher("service.name", "api"), matcher("user.id", CLIENT)];
        let report = submit_logs(&store, &policy, matchers.clone(), base)
            .await
            .expect("plaintext matchers proceed without a marker");
        assert_eq!(report.requests.len(), 1);
        assert_eq!(report.requests[0].0.request_id, base);
        let stored = stored_request(&store, Signal::Logs, base).await;
        assert_eq!(predicate(&stored), matchers);
        assert_eq!(stored_marker(store.as_ref()).await, None);
        assert_eq!(request_keys(store.as_ref()).await.len(), 1);
    }

    /// No marker and an empty policy proceeds as before: the address is
    /// submitted as written and no marker is created.
    #[tokio::test]
    async fn an_empty_policy_without_a_marker_submits_and_creates_no_marker() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let base = Uuid::from_u128(19);
        submit_logs(
            &store,
            &IpcryptPolicy::empty(),
            vec![matcher("client.ip", CLIENT)],
            base,
        )
        .await
        .expect("submit");
        let stored = stored_request(&store, Signal::Logs, base).await;
        assert_eq!(predicate(&stored), vec![matcher("client.ip", CLIENT)]);
        assert_eq!(stored_marker(store.as_ref()).await, None);
    }

    /// No marker means the bucket's data was written without the policy, so
    /// an encrypted matcher would match nothing: refused, and neither the
    /// marker nor a request is written.
    #[tokio::test]
    async fn an_encrypted_matcher_without_a_marker_is_refused_and_writes_nothing() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let policy = policy(TWO_EPOCH_POLICY);
        let err = submit_logs(
            &store,
            &policy,
            vec![matcher("service.name", "api"), matcher("client.ip", CLIENT)],
            Uuid::from_u128(17),
        )
        .await
        .expect_err("an encrypted matcher on a bucket with no marker must be refused");
        let all: Vec<String> = list_all(store.as_ref(), "")
            .await
            .expect("list")
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert!(
            !all.iter().any(|k| k == IPCRYPT_POLICY_KEY),
            "erase submit created the marker: {all:?}"
        );
        assert!(request_keys(store.as_ref()).await.is_empty(), "{all:?}");
        assert!(all.is_empty(), "{all:?}");
        let message = format!("{err:#}");
        assert!(message.contains("refusing to erase submit"), "{message}");
        assert!(
            message.contains("written without the IPCrypt policy"),
            "{message}"
        );
        assert!(
            message.contains("--plaintext-matcher KEY=VALUE instead of --matcher"),
            "{message}"
        );
        assert!(message.contains("\"client.ip\""), "{message}");
        assert!(!message.contains("\"service.name\""), "{message}");
    }

    #[tokio::test]
    async fn a_marker_mismatch_refuses_and_writes_no_request() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let other = [7u8; 32];
        check_marker(store.as_ref(), other)
            .await
            .expect("seed marker");
        let policy = policy(TWO_EPOCH_POLICY);
        let err = submit_logs(
            &store,
            &policy,
            vec![matcher("client.ip", CLIENT)],
            Uuid::from_u128(14),
        )
        .await
        .expect_err("a different policy must be refused");
        let message = format!("{err:#}");
        assert!(message.contains("refusing to erase submit"), "{message}");
        assert!(message.contains(&hex::encode(other)), "{message}");
        assert!(
            message.contains(&hex::encode(policy.fingerprint())),
            "{message}"
        );
        assert!(request_keys(store.as_ref()).await.is_empty());
    }

    #[tokio::test]
    async fn a_marker_read_failure_refuses_and_writes_nothing() {
        let faulty = Arc::new(FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(
                FaultRule::new(Op::Get, ScriptedFault::Transient("marker read".into()))
                    .with_key_contains(IPCRYPT_POLICY_KEY),
            ),
        ));
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
        let policy = policy(TWO_EPOCH_POLICY);
        let err = submit_logs(
            &store,
            &policy,
            vec![matcher("client.ip", CLIENT)],
            Uuid::from_u128(15),
        )
        .await
        .expect_err("a failed marker read must refuse");
        assert!(
            format!("{err:#}").contains("refusing to erase submit"),
            "{err:#}"
        );
        assert_eq!(faulty.fault_count(Op::Get, FaultKind::Transient), 1);
        let keys = list_all(faulty.inner(), "").await.expect("list");
        assert!(keys.is_empty(), "{keys:?}");
    }

    /// A write failing part-way names the base id, and rerunning with it
    /// submits only the requests left out: the rerun derives the same ids, so
    /// the stored requests are exactly the four epoch combinations.
    #[tokio::test]
    async fn a_failure_part_way_names_the_base_id_and_a_rerun_finishes() {
        let faulty = Arc::new(FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(
                FaultRule::new(Op::Put, ScriptedFault::Transient("second request".into()))
                    .with_key_contains("/del/")
                    .with_occurrence(Occurrence::Nth(2)),
            ),
        ));
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
        let policy = policy(TWO_EPOCH_POLICY);
        check_marker(store.as_ref(), policy.fingerprint())
            .await
            .expect("seed marker");
        let base = Uuid::from_u128(16);
        let matchers = vec![matcher("client.ip", CLIENT), matcher("host.ip", HOST)];
        let err = submit_logs(&store, &policy, matchers.clone(), base)
            .await
            .expect_err("the second write fails");
        let message = format!("{err:#}");
        assert!(
            message.contains(&format!(
                "failed after 1 of 4 were submitted; rerun with --request-id {base} to finish"
            )),
            "{message}"
        );
        assert_eq!(faulty.fault_count(Op::Put, FaultKind::Transient), 1);
        assert_eq!(request_keys(faulty.inner()).await.len(), 1);

        let rerun = submit_logs(&store, &policy, matchers, base)
            .await
            .expect("rerun");
        assert_eq!((rerun.created, rerun.already_present), (3, 1));
        assert_eq!(faulty.fault_count(Op::Put, FaultKind::Transient), 1);

        let mut expected_keys = Vec::new();
        for (client_epoch, host_epoch) in [(2u32, 3u32), (2, 1), (1, 3), (1, 1)] {
            let epochs = vec![
                EncryptedMatcher {
                    key: "client.ip".to_string(),
                    rule_key: "client.ip".to_string(),
                    epoch: client_epoch,
                },
                EncryptedMatcher {
                    key: "host.ip".to_string(),
                    rule_key: "host.ip".to_string(),
                    epoch: host_epoch,
                },
            ];
            let id = derived_request_id(base, &epochs);
            let stored = stored_request(&store, Signal::Logs, id).await;
            assert_eq!(
                predicate(&stored),
                vec![
                    matcher(
                        "client.ip",
                        &ciphertext(Variant::Deterministic, client_epoch, CLIENT)
                    ),
                    matcher("host.ip", &ciphertext(Variant::Prefix, host_epoch, HOST)),
                ],
                "epochs {client_epoch}/{host_epoch}"
            );
            expected_keys.push(
                keys::erasure_request_key(&TenantId::new(TENANT).hash(), Signal::Logs, id)
                    .expect("request key"),
            );
        }
        let mut stored_keys = request_keys(faulty.inner()).await;
        stored_keys.sort();
        expected_keys.sort();
        assert_eq!(stored_keys, expected_keys);
    }

    /// A conflicting request fails the same way on every rerun, so the error
    /// for it carries no rerun hint.
    #[tokio::test]
    async fn a_conflicting_request_in_a_fan_out_gives_no_rerun_hint() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(20);
        let first = vec![EncryptedMatcher {
            key: "client.ip".to_string(),
            rule_key: "client.ip".to_string(),
            epoch: 2,
        }];
        submit(
            Arc::clone(&store),
            TENANT,
            SignalArg::Logs,
            vec![matcher("client.ip", "something else")],
            0,
            0,
            String::new(),
            derived_request_id(base, &first),
            NOW_NS,
        )
        .await
        .expect("seed a different request under the first derived id");
        let err = submit_logs(&store, &policy, vec![matcher("client.ip", CLIENT)], base)
            .await
            .expect_err("a conflicting request must fail");
        let message = format!("{err:#}");
        assert!(
            message.contains("failed after 0 of 2 were submitted"),
            "{message}"
        );
        assert!(
            message.contains("a conflicting erasure request already exists"),
            "{message}"
        );
        assert!(!message.contains("rerun"), "{message}");
    }

    /// A plaintext matcher is submitted as written beside the ordinary
    /// matchers, a warning names its key, and with no marker the request
    /// proceeds and writes none.
    #[tokio::test]
    async fn a_plaintext_matcher_submits_the_raw_value_and_warns() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let policy = policy(TWO_EPOCH_POLICY);
        let base = Uuid::from_u128(21);
        let (result, out, warnings) = submit_plaintext(
            &store,
            &policy,
            SignalArg::Logs,
            vec![matcher("service.name", "api")],
            vec![matcher("client.ip", CLIENT), matcher("host.ip", HOST)],
            base,
        )
        .await;
        let report = result.expect("plaintext matchers proceed without a marker");
        assert_eq!(report.requests.len(), 1);
        assert_eq!(report.requests[0].0.request_id, base);
        let stored = stored_request(&store, Signal::Logs, base).await;
        assert_eq!(
            predicate(&stored),
            vec![
                matcher("service.name", "api"),
                matcher("client.ip", CLIENT),
                matcher("host.ip", HOST),
            ]
        );
        assert_eq!(stored_marker(store.as_ref()).await, None);
        assert_eq!(request_keys(store.as_ref()).await.len(), 1);
        assert_eq!(
            warnings,
            "warning: --plaintext-matcher values for \"client.ip\", \"host.ip\" are submitted \
             unencrypted, so the erasure log will store them in the clear\n"
        );
        assert_eq!(out, "");
    }

    /// Plaintext matchers alone also proceed on a bucket whose marker
    /// carries the policy: they match data written before the rules.
    #[tokio::test]
    async fn a_plaintext_matcher_proceeds_under_a_matching_marker() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(22);
        let (result, _, warnings) = submit_plaintext(
            &store,
            &policy,
            SignalArg::Logs,
            Vec::new(),
            vec![matcher("client.ip", CLIENT)],
            base,
        )
        .await;
        result.expect("submit");
        let stored = stored_request(&store, Signal::Logs, base).await;
        assert_eq!(predicate(&stored), vec![matcher("client.ip", CLIENT)]);
        assert!(warnings.contains("\"client.ip\""), "{warnings}");
    }

    /// A plaintext matcher combined with a matcher the policy encrypts can
    /// match no record, so the command is refused before anything is
    /// written, marker or no marker.
    #[tokio::test]
    async fn a_plaintext_matcher_with_an_encrypted_matcher_is_refused_and_writes_nothing() {
        let policy = policy(TWO_EPOCH_POLICY);
        for marked in [true, false] {
            let store = if marked {
                store_with_marker(&policy).await
            } else {
                Arc::new(MemoryStore::new()) as Arc<dyn ObjectStoreBackend>
            };
            let (result, out, warnings) = submit_plaintext(
                &store,
                &policy,
                SignalArg::Logs,
                vec![matcher("host.ip", HOST), matcher("service.name", "api")],
                vec![matcher("client.ip", CLIENT)],
                Uuid::from_u128(23),
            )
            .await;
            let err = result.expect_err("a mixed command must be refused");
            let message = format!("{err:#}");
            assert!(
                message.contains(
                    "--plaintext-matcher on \"client.ip\" is combined with --matcher on \
                     \"host.ip\""
                ),
                "marked {marked}: {message}"
            );
            assert!(message.contains("conjunction"), "{message}");
            assert!(message.contains("Nothing was written"), "{message}");
            let all: Vec<String> = list_all(store.as_ref(), "")
                .await
                .expect("list")
                .into_iter()
                .map(|o| o.key)
                .collect();
            let expected: Vec<String> = if marked {
                vec![IPCRYPT_POLICY_KEY.to_string()]
            } else {
                Vec::new()
            };
            assert_eq!(all, expected, "marked {marked}");
            assert_eq!((out.as_str(), warnings.as_str()), ("", ""));
        }
    }

    /// Plaintext matchers alone still need the marker to hold the local
    /// policy: a marker naming a different policy refuses, and nothing is
    /// written.
    #[tokio::test]
    async fn a_plaintext_matcher_alone_against_a_marker_mismatch_is_refused() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let other = [7u8; 32];
        check_marker(store.as_ref(), other)
            .await
            .expect("seed marker");
        let policy = policy(TWO_EPOCH_POLICY);
        let (result, out, warnings) = submit_plaintext(
            &store,
            &policy,
            SignalArg::Logs,
            Vec::new(),
            vec![matcher("client.ip", CLIENT)],
            Uuid::from_u128(29),
        )
        .await;
        let message = format!("{:#}", result.expect_err("a different policy must refuse"));
        assert!(message.contains("refusing to erase submit"), "{message}");
        assert!(message.contains(&hex::encode(other)), "{message}");
        assert!(
            message.contains(&hex::encode(policy.fingerprint())),
            "{message}"
        );
        let all: Vec<String> = list_all(store.as_ref(), "")
            .await
            .expect("list")
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert_eq!(all, vec![IPCRYPT_POLICY_KEY.to_string()]);
        assert_eq!((out.as_str(), warnings.as_str()), ("", ""));
    }

    /// A marker read that fails is not an absent marker for plaintext
    /// matchers either: refused, and nothing is written.
    #[tokio::test]
    async fn a_plaintext_matcher_alone_with_a_marker_read_failure_is_refused() {
        let faulty = Arc::new(FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(
                FaultRule::new(Op::Get, ScriptedFault::Transient("marker read".into()))
                    .with_key_contains(IPCRYPT_POLICY_KEY),
            ),
        ));
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
        let policy = policy(TWO_EPOCH_POLICY);
        let (result, out, warnings) = submit_plaintext(
            &store,
            &policy,
            SignalArg::Logs,
            Vec::new(),
            vec![matcher("client.ip", CLIENT)],
            Uuid::from_u128(30),
        )
        .await;
        let message = format!(
            "{:#}",
            result.expect_err("a failed marker read must refuse")
        );
        assert!(message.contains("refusing to erase submit"), "{message}");
        assert_eq!(faulty.fault_count(Op::Get, FaultKind::Transient), 1);
        let keys = list_all(faulty.inner(), "").await.expect("list");
        assert!(keys.is_empty(), "{keys:?}");
        assert_eq!((out.as_str(), warnings.as_str()), ("", ""));
    }

    /// A plaintext matcher on a key with no rule for the signal is refused:
    /// an ordinary matcher already submits it as written.
    #[tokio::test]
    async fn a_plaintext_matcher_on_a_key_with_no_rule_is_refused() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        // Logs look rules up by the raw key, so the sanitized spelling has none.
        // Metrics sanitize the key, and `service_name` still names no rule.
        for (signal, key) in [
            (SignalArg::Logs, "service.name"),
            (SignalArg::Logs, "client_ip"),
            (SignalArg::Metrics, "service_name"),
        ] {
            let (result, out, warnings) = submit_plaintext(
                &store,
                &policy,
                signal,
                Vec::new(),
                vec![matcher(key, CLIENT)],
                Uuid::from_u128(24),
            )
            .await;
            let message = format!("{:#}", result.expect_err("an unruled key must be refused"));
            assert!(
                message.contains(&format!(
                    "--plaintext-matcher keys \"{key}\" have no IPCrypt rule for --signal {}, \
                     so an ordinary --matcher already submits their values as written",
                    signal_name(signal)
                )),
                "{message}"
            );
            assert_eq!((out.as_str(), warnings.as_str()), ("", ""));
        }
        let (result, _, _) = submit_plaintext(
            &store,
            &IpcryptPolicy::empty(),
            SignalArg::Logs,
            Vec::new(),
            vec![matcher("client.ip", CLIENT)],
            Uuid::from_u128(25),
        )
        .await;
        let message = format!("{:#}", result.expect_err("no policy, no rule"));
        assert!(message.contains("have no IPCrypt rule"), "{message}");
        assert!(request_keys(store.as_ref()).await.is_empty());
    }

    /// Metric signals look a plaintext matcher's key up by its sanitized
    /// form, so the stored label name `client_ip` finds the `client.ip` rule.
    #[tokio::test]
    async fn a_metric_plaintext_matcher_is_ruled_through_its_sanitized_label_name() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        let base = Uuid::from_u128(26);
        let (result, _, _) = submit_plaintext(
            &store,
            &policy,
            SignalArg::Metrics,
            Vec::new(),
            vec![matcher("client_ip", CLIENT)],
            base,
        )
        .await;
        result.expect("submit");
        let stored = stored_request(&store, Signal::Metrics, base).await;
        assert_eq!(predicate(&stored), vec![matcher("client_ip", CLIENT)]);
    }

    /// A metric matcher's fan-out line names the rule when the label name
    /// differs from it.
    #[tokio::test]
    async fn a_metric_fan_out_line_names_the_rule_key() {
        let policy = policy(TWO_EPOCH_POLICY);
        let store = store_with_marker(&policy).await;
        let (result, out, _) = submit_plaintext(
            &store,
            &policy,
            SignalArg::Metrics,
            vec![matcher("client_ip", CLIENT)],
            Vec::new(),
            Uuid::from_u128(27),
        )
        .await;
        let report = result.expect("submit");
        for ((plan, _), epoch) in report.requests.iter().zip([2u32, 1]) {
            assert!(
                out.contains(&format!(
                    "  {} (client_ip (rule client.ip) epoch {epoch})\n    ravel-cli erase status \
                     --tenant acme --signal metrics --request-id {}\n",
                    plan.request_id, plan.request_id
                )),
                "{out}"
            );
        }
    }

    /// A marker holding a non-empty policy's fingerprint refuses a submit
    /// made with an empty local policy, which would leave the address in the
    /// clear while the stored data holds ciphertext.
    #[tokio::test]
    async fn an_empty_local_policy_against_a_policy_marker_is_refused() {
        let store = store_with_marker(&policy(TWO_EPOCH_POLICY)).await;
        let empty = IpcryptPolicy::empty();
        let err = submit_logs(
            &store,
            &empty,
            vec![matcher("client.ip", CLIENT)],
            Uuid::from_u128(28),
        )
        .await
        .expect_err("an empty local policy must not match a policy marker");
        let message = format!("{err:#}");
        assert!(message.contains("refusing to erase submit"), "{message}");
        assert!(
            message.contains(&hex::encode(policy(TWO_EPOCH_POLICY).fingerprint())),
            "{message}"
        );
        assert!(
            message.contains(&hex::encode(empty.fingerprint())),
            "{message}"
        );
        assert!(request_keys(store.as_ref()).await.is_empty());
    }

    #[test]
    fn shell_word_quotes_only_what_a_shell_would_split() {
        assert_eq!(shell_word("acme"), "acme");
        assert_eq!(shell_word("team-a.prod"), "team-a.prod");
        assert_eq!(shell_word("a b"), "'a b'");
        assert_eq!(shell_word("it's"), r"'it'\''s'");
        assert_eq!(shell_word(""), "''");
    }
}

/// `erase verify` on MemoryStore fixtures (#5069). Every fixture is seeded
/// record by record; none is copied from another bucket.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod verify_tests {
    use super::*;
    use bytes::Bytes;
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotPartRef};
    use ravel_proto::commit::v1::{
        CompactionInputIdentity, CompactionPart, ErasureBucketDrop, RewriteDrop,
    };

    const TENANT: &str = "verify-tenant";
    const SHARD: u32 = 0;
    const NS: i64 = VERIFY_NS_PER_HOUR;
    /// The hour the request's rewrite covered; its events are the window.
    const H_OLD: u32 = 490_000;
    /// In scope (before the acknowledgement) but outside the event window.
    const H_OTHER: u32 = H_OLD + 1;
    /// Opened after the acknowledgement.
    const H_AFTER: u32 = H_OLD + 20;
    const ACK_NS: i64 = (H_OLD as i64 + 5) * NS;
    const NOW_NS: i64 = (H_OLD as i64 + 100) * NS;
    const REQUEST: Uuid = Uuid::from_u128(0x5069);
    const OTHER_REQUEST: Uuid = Uuid::from_u128(0x5070);

    fn tenant_hash() -> TenantHash {
        TenantId::new(TENANT).hash()
    }

    fn store() -> Arc<MemoryStore> {
        Arc::new(MemoryStore::with_page_size(2))
    }

    fn window() -> (i64, i64) {
        (i64::from(H_OLD) * NS, i64::from(H_OLD + 1) * NS)
    }

    fn hour_ns(hour: u32) -> i64 {
        i64::from(hour) * NS
    }

    /// One published L0 object: its commit record, data object and the
    /// identity a snapshot entry carries.
    #[derive(Clone)]
    struct L0 {
        record: ravel_proto::commit::v1::CommitRecord,
        data_key: String,
    }

    impl L0 {
        fn identity(&self) -> CompactionInputIdentity {
            CompactionInputIdentity {
                writer_id: self.record.writer_id.clone(),
                writer_epoch: self.record.writer_epoch,
                writer_seq: self.record.writer_seq,
            }
        }

        fn entry(&self) -> SnapshotEntry {
            SnapshotEntry {
                level: 0,
                shard: self.record.shard,
                ingest_hour_bucket: self.record.ingest_hour_bucket,
                writer_id: Uuid::parse_str(&self.record.writer_id)
                    .unwrap()
                    .as_bytes()
                    .to_vec(),
                writer_epoch: self.record.writer_epoch,
                writer_seq: self.record.writer_seq,
                content_hash: self.record.content_hash.clone(),
                object_size: self.record.object_size,
                min_event_ts_ns: self.record.min_event_ts_ns,
                max_event_ts_ns: self.record.max_event_ts_ns,
                sample_count: self.record.sample_count,
                series_count: self.record.series_count,
                segment_format_version: self.record.segment_format_version,
                created_unix_ns: self.record.created_unix_ns,
                declared_column_stats: Vec::new(),
            }
        }
    }

    async fn put_l0(
        store: &dyn ObjectStoreBackend,
        hour: u32,
        writer: u128,
        seq: u64,
        event_ns: i64,
    ) -> L0 {
        put_l0_at(store, SHARD, hour, writer, seq, (event_ns, event_ns + 10)).await
    }

    /// [`put_l0`] in any shard, with the stored event bounds given as-is.
    async fn put_l0_at(
        store: &dyn ObjectStoreBackend,
        shard: u32,
        hour: u32,
        writer: u128,
        seq: u64,
        (min_event_ts_ns, max_event_ts_ns): (i64, i64),
    ) -> L0 {
        let payload = format!("l0-{writer}-{seq}").into_bytes();
        let created = hour_ns(hour) + 1_000;
        let record = record::build(NewCommitRecord {
            tenant_hash: tenant_hash(),
            signal: Signal::Metrics,
            shard,
            writer_id: Uuid::from_u128(writer),
            writer_epoch: 1,
            writer_seq: seq,
            object_size: payload.len() as u64,
            content_hash: *blake3::hash(&payload).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns,
            max_event_ts_ns,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: 1,
            created_unix_ns: created,
            ingest_hour_bucket: hour,
        })
        .expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&record).expect("data key");
        publish::put_data_object(store, &data_key, Bytes::from(payload))
            .await
            .expect("put data object");
        publish::publish(store, &record, &RetryPolicy::default())
            .await
            .expect("publish");
        L0 { record, data_key }
    }

    /// One published rewrite record with one output part.
    struct Rewrite {
        key: String,
        record: RewriteRecord,
    }

    impl Rewrite {
        fn entry(&self) -> SnapshotEntry {
            let part = &self.record.parts[0];
            SnapshotEntry {
                level: 1,
                shard: self.record.shard,
                ingest_hour_bucket: self.record.ingest_hour_bucket,
                writer_id: self.record.input_set_hash.clone(),
                writer_epoch: u64::from(part.part_index),
                writer_seq: 0,
                content_hash: part.content_hash.clone(),
                object_size: part.object_size,
                min_event_ts_ns: part.min_event_ts_ns,
                max_event_ts_ns: part.max_event_ts_ns,
                sample_count: part.sample_count,
                series_count: part.series_count,
                segment_format_version: part.segment_format_version,
                created_unix_ns: self.record.created_unix_ns,
                declared_column_stats: Vec::new(),
            }
        }
    }

    async fn put_rewrite(
        store: &dyn ObjectStoreBackend,
        hour: u32,
        inputs: &[&L0],
        superseded_record_key: Option<&str>,
        applied: &[Uuid],
    ) -> Rewrite {
        let mut identities: Vec<CompactionInputIdentity> =
            inputs.iter().map(|l0| l0.identity()).collect();
        identities.sort_by(|a, b| {
            (&a.writer_id, a.writer_epoch, a.writer_seq).cmp(&(
                &b.writer_id,
                b.writer_epoch,
                b.writer_seq,
            ))
        });
        let mut applied_ids: Vec<String> = applied.iter().map(Uuid::to_string).collect();
        applied_ids.sort();
        let input_set_hash = erasure::compute_rewrite_input_set_hash(
            &identities,
            superseded_record_key,
            &applied_ids,
        );
        let payload = format!("rw-{}", hex::encode(&input_set_hash[..8])).into_bytes();
        let part = CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0u8; 16],
            content_hash: blake3::hash(&payload).as_bytes().to_vec(),
            object_size: payload.len() as u64,
            sample_count: 1,
            series_count: 1,
            run_count: 1,
            min_event_ts_ns: hour_ns(hour) + 100,
            max_event_ts_ns: hour_ns(hour) + 200,
            segment_format_version: u32::from(ravel_segment::VERSION_V7),
            declared_column_stats: Vec::new(),
        };
        let record = RewriteRecord {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            shard: SHARD,
            ingest_hour_bucket: hour,
            inputs: identities,
            input_set_hash: input_set_hash.to_vec(),
            parts: vec![part.clone()],
            drops: applied_ids
                .iter()
                .map(|id| RewriteDrop {
                    request_id: id.clone(),
                    dropped_count: 1,
                })
                .collect(),
            created_unix_ns: ACK_NS + NS,
            superseded_record_key: superseded_record_key.unwrap_or_default().to_string(),
            count_index: None,
        };
        let part_key = keys::reconstruct_rewrite_part_key(&record, &part).expect("part key");
        store
            .put(&part_key, Bytes::from(payload), PutOptions::default())
            .await
            .expect("put part");
        let key = keys::rewrite_record_key_for(&record).expect("rewrite key");
        store
            .put(
                &key,
                erasure::encode_rewrite(&record),
                PutOptions::default(),
            )
            .await
            .expect("put rewrite record");
        Rewrite { key, record }
    }

    async fn put_dreq(store: &dyn ObjectStoreBackend, window: (i64, i64)) {
        let record = ErasureRequest {
            format_version: erasure::FORMAT_VERSION,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: REQUEST.to_string(),
            created_unix_ns: ACK_NS,
            predicate: vec![ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: "u123".to_string(),
            }],
            window_start_ns: window.0,
            window_end_ns: window.1,
            reason: String::new(),
        };
        let key = keys::erasure_request_key(&tenant_hash(), Signal::Metrics, REQUEST).unwrap();
        store
            .put(
                &key,
                erasure::encode_request(&record),
                PutOptions::default(),
            )
            .await
            .expect("put dreq");
    }

    async fn put_done(store: &dyn ObjectStoreBackend, buckets: &[u32]) {
        let buckets: Vec<(u32, u32)> = buckets.iter().map(|hour| (SHARD, *hour)).collect();
        put_done_in(store, &buckets).await;
    }

    /// [`put_done`] naming `(shard, hour)` buckets.
    async fn put_done_in(store: &dyn ObjectStoreBackend, buckets: &[(u32, u32)]) {
        put_done_acknowledged(store, buckets, ACK_NS).await;
    }

    /// [`put_done_in`] with the acknowledgement time given.
    async fn put_done_acknowledged(
        store: &dyn ObjectStoreBackend,
        buckets: &[(u32, u32)],
        requested_unix_ns: i64,
    ) {
        let record = ErasureCompletion {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: REQUEST.to_string(),
            predicate_hash: vec![9u8; 32],
            bucket_drops: buckets
                .iter()
                .map(|(shard, hour)| ErasureBucketDrop {
                    signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
                    shard: *shard,
                    ingest_hour_bucket: *hour,
                    dropped_count: 1,
                })
                .collect(),
            requested_unix_ns,
            completed_unix_ns: requested_unix_ns + 2 * NS,
            deferral_cause: 0,
        };
        let key = keys::erasure_completion_key(&tenant_hash(), Signal::Metrics, REQUEST).unwrap();
        store
            .put(
                &key,
                erasure::encode_completion(&record),
                PutOptions::default(),
            )
            .await
            .expect("put done");
    }

    /// Publish a HEAD with one part covering `[0, watermark]` that carries
    /// `entries` (sorted here) and `retired_hours`.
    async fn put_head(
        store: &dyn ObjectStoreBackend,
        watermark: u32,
        entries: Vec<SnapshotEntry>,
        retired_hours: Vec<u32>,
    ) {
        put_head_with_shards(store, watermark, entries, retired_hours, 1).await;
    }

    /// [`put_head`] with HEAD's recorded shard count given.
    async fn put_head_with_shards(
        store: &dyn ObjectStoreBackend,
        watermark: u32,
        mut entries: Vec<SnapshotEntry>,
        retired_hours: Vec<u32>,
        shard_count: u32,
    ) {
        entries.sort_by(|a, b| {
            (
                a.ingest_hour_bucket,
                a.shard,
                a.writer_id.as_slice(),
                a.writer_epoch,
                a.writer_seq,
            )
                .cmp(&(
                    b.ingest_hour_bucket,
                    b.shard,
                    b.writer_id.as_slice(),
                    b.writer_epoch,
                    b.writer_seq,
                ))
        });
        let signal_code = ravel_commit::signal::to_proto(Signal::Metrics) as u32;
        let part = ravel_catalog::encode_part(tenant_hash().0, signal_code, 1, watermark, &entries)
            .expect("encode part");
        let digest = blake3::hash(&part);
        let part_key = format!(
            "t/{}/catalog/{}/snap/{}.{}.csnap",
            tenant_hash().to_hex(),
            Signal::Metrics.key_prefix(),
            keys::ingest_hour_string(watermark),
            hex::encode(&digest.as_bytes()[..8])
        );
        store
            .put(&part_key, Bytes::from(part.clone()), PutOptions::default())
            .await
            .expect("put part");
        let mut head = SnapshotHead {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: signal_code,
            shard_count,
            watermark_hour: watermark,
            parts: vec![SnapshotPartRef {
                key: part_key,
                blake3: digest.as_bytes().to_vec(),
                size: part.len() as u64,
                entry_count: entries.len() as u64,
                watermark_hour: watermark,
                min_hour: 0,
                column_stats: None,
                key_index: Vec::new(),
                retired_hours,
            }],
            folder_id: vec![1u8; 16],
            created_unix_ns: NOW_NS,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        head.format_version = ravel_catalog::head_format_version_for(&head);
        let bytes = ravel_catalog::encode_head(&head).expect("encode head");
        store
            .put(
                &crate::catalog::head_key(&tenant_hash(), Signal::Metrics),
                Bytes::from(bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");
    }

    /// The common fixture: in `H_OLD`, L0 inputs `a` and `b` (events in the
    /// window) and a rewrite that superseded both and applied the request; in
    /// `H_OTHER`, L0 `c` with events outside the window; in `H_AFTER`, L0 `d`
    /// ingested after the acknowledgement with events inside the window.
    struct Fixture {
        a: L0,
        b: L0,
        c: L0,
        rewrite: Rewrite,
    }

    async fn seed(store: &dyn ObjectStoreBackend) -> Fixture {
        let a = put_l0(store, H_OLD, 0xA1, 1, hour_ns(H_OLD) + 10).await;
        let b = put_l0(store, H_OLD, 0xA2, 2, hour_ns(H_OLD) + 20).await;
        let c = put_l0(store, H_OTHER, 0xC1, 1, hour_ns(H_OTHER) + 10).await;
        put_l0(store, H_AFTER, 0xD1, 1, hour_ns(H_OLD) + 30).await;
        let rewrite = put_rewrite(store, H_OLD, &[&a, &b], None, &[REQUEST]).await;
        Fixture { a, b, c, rewrite }
    }

    async fn run(store: Arc<MemoryStore>) -> VerifyReport {
        verify(store, TENANT, SignalArg::Metrics, REQUEST, Some(1), NOW_NS).await
    }

    fn keys_of(findings: &[Finding]) -> Vec<String> {
        let mut keys: Vec<String> = findings.iter().filter_map(|f| f.key.clone()).collect();
        keys.sort();
        keys
    }

    async fn store_contents(store: &MemoryStore) -> Vec<(String, Bytes)> {
        let mut out = Vec::new();
        for meta in list_all(store, "").await.expect("list") {
            let got = store.get(&meta.key, GetRange::Full).await.expect("get");
            out.push((meta.key, got.data));
        }
        out
    }

    /// The acceptance test of #5069: a completed request whose evidence is
    /// missing is unknown, never verified. The `.dreq` is gone (so the window
    /// is unknown), and the completion names `H_OLD`, where no rewrite record
    /// applied the request. Served `a` and `c` cannot be ruled out; `d` was
    /// ingested after the request. HEAD names `a` in the bucket whose
    /// superseded set cannot be enumerated, and `c` in a bucket the
    /// completion does not name.
    #[tokio::test]
    async fn verify_reports_unknown_without_evidence() {
        let mem = store();
        let a = put_l0(mem.as_ref(), H_OLD, 0xA1, 1, hour_ns(H_OLD) + 10).await;
        let c = put_l0(mem.as_ref(), H_OTHER, 0xC1, 1, hour_ns(H_OTHER) + 10).await;
        let d = put_l0(mem.as_ref(), H_AFTER, 0xD1, 1, hour_ns(H_OLD) + 30).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![a.entry(), c.entry()],
            Vec::new(),
        )
        .await;

        let report = run(mem.clone()).await;

        assert_eq!(report.request.verdict, Verdict::Verified);
        assert_eq!(report.request.state, RequestRecordState::Completed);
        assert!(!report.request.dreq_present);
        assert_eq!(report.request.notes.len(), 1, "{:?}", report.request.notes);

        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown);
        assert_eq!(served.objects_checked, 3);
        assert_eq!(served.rewritten, 0);
        assert_eq!(served.after_request, 1);
        assert_eq!(served.outside_window, 0);
        assert!(served.findings.failed.is_empty());
        let mut expected = vec![a.data_key.clone(), c.data_key.clone()];
        expected.sort();
        assert_eq!(keys_of(&served.findings.unknown), expected);
        assert_eq!(served.findings.unknown.len(), 3, "{served:?}");
        assert!(!keys_of(&served.findings.unknown).contains(&d.data_key));

        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown);
        assert_eq!(head.head_present, Some(true));
        assert_eq!(head.parts_read, 1);
        assert_eq!(head.entries_checked, 2);
        assert_eq!(head.applying_rewrites, 0);
        assert_eq!(head.superseded_objects, 0);
        // `a` sits in the incomplete bucket; `c` in `H_OTHER`, which the
        // completion does not name, and with the window unknown it overlaps.
        assert_eq!(keys_of(&head.findings.unknown), expected);
        assert_eq!(head.findings.unknown.len(), 3, "{head:?}");
        assert!(head.findings.failed.is_empty());

        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// A completed request whose rewrite covered every in-scope object in the
    /// window verifies, with exact counts, with HEAD absent and then with a
    /// HEAD folded after the rewrite. Verify writes nothing.
    #[tokio::test]
    async fn a_fully_rewritten_request_verifies() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;

        let before = store_contents(&mem).await;
        let report = run(mem.clone()).await;
        assert_eq!(
            store_contents(&mem).await,
            before,
            "verify wrote to the store"
        );

        assert_eq!(report.request.verdict, Verdict::Verified);
        assert!(report.request.dreq_present);
        assert_eq!(report.request.window_start_ns, Some(window().0));
        assert_eq!(report.request.completion_buckets, 1);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Verified, "{served:?}");
        assert_eq!(served.shard_count, Some(1));
        assert_eq!(served.objects_checked, 3);
        assert_eq!(served.rewritten, 1);
        assert_eq!(served.after_request, 1);
        assert_eq!(served.outside_window, 1);
        assert_eq!(served.findings, Findings::default());
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Verified);
        assert_eq!(head.head_present, Some(false));
        assert_eq!(head.applying_rewrites, 1);
        assert_eq!(head.superseded_objects, 2);
        assert_eq!(report.verdict, Verdict::Verified);
        assert_eq!(report.exit_code, VERIFY_EXIT_VERIFIED);

        // A HEAD folded after the rewrite names its output and `c`; `d` is
        // above the watermark and comes from the listing.
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.rewrite.entry(), fx.c.entry()],
            Vec::new(),
        )
        .await;
        let report = run(mem.clone()).await;
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Verified, "{served:?}");
        assert_eq!(
            (
                served.objects_checked,
                served.rewritten,
                served.after_request,
                served.outside_window
            ),
            (3, 1, 1, 1)
        );
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Verified, "{head:?}");
        assert_eq!(head.head_present, Some(true));
        assert_eq!((head.parts_read, head.entries_checked), (1, 2));
        assert_eq!(report.exit_code, VERIFY_EXIT_VERIFIED);

        // With no provisioning record and no --shards, nothing decides the
        // shard count, so the served set is unknown and nothing is verified.
        let report = verify(
            mem.clone(),
            TENANT,
            SignalArg::Metrics,
            REQUEST,
            None,
            NOW_NS,
        )
        .await;
        assert_eq!(report.served_set.verdict, Verdict::Unknown);
        assert_eq!(report.served_set.shard_count, None);
        assert_eq!(report.served_set.objects_checked, 0);
        assert_eq!(report.served_set.findings.unknown.len(), 1);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// A HEAD still naming the rewrite's inputs serves them below its
    /// watermark: the served set fails naming both keys, and so does HEAD.
    #[tokio::test]
    async fn a_served_superseded_object_fails_naming_its_key() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.a.entry(), fx.b.entry(), fx.c.entry()],
            Vec::new(),
        )
        .await;

        let report = run(mem.clone()).await;

        let mut superseded = vec![fx.a.data_key.clone(), fx.b.data_key.clone()];
        superseded.sort();
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Failed);
        assert_eq!(served.objects_checked, 4);
        assert_eq!(keys_of(&served.findings.failed), superseded);
        assert!(
            served.findings.failed[0].reason.contains(&fx.rewrite.key),
            "{:?}",
            served.findings.failed
        );
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Failed);
        assert_eq!(keys_of(&head.findings.failed), superseded);
        assert_eq!(report.verdict, Verdict::Failed);
        assert_eq!(report.exit_code, VERIFY_EXIT_FAILED);
    }

    /// HEAD still carries an entry for a superseded input in an hour it has
    /// retired, so no resolve serves it: the served set verifies and only the
    /// HEAD check finds it. A verify that checked the served set alone would
    /// report verified here.
    #[tokio::test]
    async fn a_head_part_naming_a_superseded_object_fails() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.a.entry(), fx.c.entry()],
            vec![H_OLD],
        )
        .await;

        let report = run(mem.clone()).await;

        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Verified, "{served:?}");
        assert_eq!(
            (
                served.objects_checked,
                served.rewritten,
                served.after_request,
                served.outside_window
            ),
            (2, 0, 1, 1)
        );
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Failed);
        assert_eq!(head.entries_checked, 2);
        assert_eq!(keys_of(&head.findings.failed), vec![fx.a.data_key.clone()]);
        assert_eq!(report.verdict, Verdict::Failed);
        assert_eq!(report.exit_code, VERIFY_EXIT_FAILED);
    }

    /// A `.dreq` with no `.done` is pending, and the other checks do not run,
    /// even though the served set holds only the rewrite's output.
    #[tokio::test]
    async fn a_pending_request_reports_pending() {
        let mem = store();
        seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;

        let report = run(mem.clone()).await;

        assert_eq!(report.request.verdict, Verdict::Pending);
        assert_eq!(report.request.state, RequestRecordState::Pending);
        assert_eq!(report.served_set.verdict, Verdict::NotRun);
        assert_eq!(report.head.verdict, Verdict::NotRun);
        assert_eq!(report.verdict, Verdict::Pending);
        assert_eq!(report.exit_code, VERIFY_EXIT_PENDING);
    }

    /// A `.done` with an empty body, a corrupt `.dreq` beside a valid `.done`,
    /// and a corrupt rewrite record each report unknown, never verified.
    #[tokio::test]
    async fn missing_or_unparsable_records_report_unknown() {
        let done_key =
            keys::erasure_completion_key(&tenant_hash(), Signal::Metrics, REQUEST).unwrap();
        let dreq_key = keys::erasure_request_key(&tenant_hash(), Signal::Metrics, REQUEST).unwrap();

        // An empty `.done` body.
        let mem = store();
        seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        mem.put(&done_key, Bytes::new(), PutOptions::default())
            .await
            .unwrap();
        let report = run(mem.clone()).await;
        assert_eq!(report.request.verdict, Verdict::Unknown);
        assert_eq!(report.request.state, RequestRecordState::Unreadable);
        assert_eq!(
            keys_of(&report.request.findings.unknown),
            vec![done_key.clone()]
        );
        assert_eq!(report.served_set.verdict, Verdict::NotRun);
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // A corrupt `.dreq` beside a valid `.done`: the served set and HEAD
        // verify, the request record does not.
        let mem = store();
        seed(mem.as_ref()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        mem.put(
            &dreq_key,
            Bytes::from_static(b"\xff\xff"),
            PutOptions::default(),
        )
        .await
        .unwrap();
        let report = run(mem.clone()).await;
        assert_eq!(report.request.verdict, Verdict::Unknown);
        assert_eq!(
            keys_of(&report.request.findings.unknown),
            vec![dreq_key.clone()]
        );
        assert_eq!(report.head.verdict, Verdict::Verified);
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // A corrupt rewrite record: its served output cannot be cleared.
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        mem.put(
            &fx.rewrite.key,
            Bytes::from_static(b"\x01\x02"),
            PutOptions::default(),
        )
        .await
        .unwrap();
        let report = run(mem.clone()).await;
        assert_eq!(report.request.verdict, Verdict::Verified);
        assert_eq!(
            report.served_set.verdict,
            Verdict::Unknown,
            "{:?}",
            report.served_set
        );
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// A served rewrite output whose own rewrite applied another request, but
    /// whose chain reaches a rewrite that applied this one, is cleared.
    #[tokio::test]
    async fn a_later_rewrite_over_the_applying_one_still_verifies() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_rewrite(
            mem.as_ref(),
            H_OLD,
            &[],
            Some(&fx.rewrite.key),
            &[OTHER_REQUEST],
        )
        .await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;

        let report = run(mem.clone()).await;

        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Verified, "{served:?}");
        assert_eq!((served.objects_checked, served.rewritten), (3, 1));
        assert_eq!(report.head.applying_rewrites, 1);
        assert_eq!(report.exit_code, VERIFY_EXIT_VERIFIED);
    }

    /// A `.done` GET that fails other than not-found is could-not-read.
    #[tokio::test]
    async fn a_failed_read_reports_could_not_read() {
        let mem = store();
        seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        let faulty = Arc::new(FaultStore::new(
            mem.clone(),
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                    .with_key_contains(".done"),
            ),
        ));
        let report = verify(
            faulty.clone(),
            TENANT,
            SignalArg::Metrics,
            REQUEST,
            Some(1),
            NOW_NS,
        )
        .await;
        assert_eq!(faulty.fault_count(Op::Get, FaultKind::Permanent), 1);
        assert_eq!(report.request.verdict, Verdict::CouldNotRead);
        assert_eq!(report.verdict, Verdict::CouldNotRead);
        assert_eq!(report.exit_code, VERIFY_EXIT_COULD_NOT_READ);
    }

    /// The text and `--json` forms carry the verdicts, the counts, each
    /// failing key and the scope note.
    #[tokio::test]
    async fn the_report_prints_verdicts_counts_and_keys() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.a.entry(), fx.b.entry(), fx.c.entry()],
            Vec::new(),
        )
        .await;
        let report = run(mem.clone()).await;

        let mut text = Vec::new();
        write_verify_report(&mut text, &report, false).unwrap();
        let text = String::from_utf8(text).unwrap();
        assert!(
            text.starts_with(&format!(
                "erase verify {REQUEST} (tenant {TENANT} signal metrics): FAILED\n"
            )),
            "{text}"
        );
        assert!(text.contains("  served set: failed (4 object(s) checked: 0 rewritten for the request, 1 ingested after it, 1 outside its event window; shard count 1)"), "{text}");
        assert!(
            text.contains(&format!("    FAILED {}: ", fx.a.data_key)),
            "{text}"
        );
        assert!(text.contains(VERIFY_SCOPE_NOTE), "{text}");

        let mut json = Vec::new();
        write_verify_report(&mut json, &report, true).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(value["verdict"], "failed");
        assert_eq!(value["exit_code"], VERIFY_EXIT_FAILED);
        assert_eq!(value["request"]["verdict"], "verified");
        assert_eq!(value["served_set"]["objects_checked"], 4);
        assert_eq!(value["served_set"]["failed"].as_array().unwrap().len(), 2);
        assert_eq!(value["head"]["verdict"], "failed");
        assert_eq!(value["head"]["superseded_objects"], 2);
    }

    /// A `.done` built field for field as the server's
    /// `write_erasure_completion` builds it when it names no bucket, as an
    /// older server's always did: no `bucket_drops`, the request's
    /// acknowledgement time, the deferral cause unspecified. The predicate
    /// hash is the server's private function of the `.dreq`; verify never
    /// reads it.
    async fn put_server_done(store: &dyn ObjectStoreBackend) {
        let record = ErasureCompletion {
            format_version: erasure::FORMAT_VERSION,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: REQUEST.to_string(),
            predicate_hash: vec![9u8; 32],
            bucket_drops: Vec::new(),
            requested_unix_ns: ACK_NS,
            completed_unix_ns: (ACK_NS + 2 * NS).max(ACK_NS),
            deferral_cause: ErasureDeferralCause::Unspecified as i32,
        };
        erasure::validate_completion(&record).expect("valid completion");
        let key = keys::erasure_completion_key_for(&record).expect("completion key");
        store
            .put(
                &key,
                erasure::encode_completion(&record),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put done");
    }

    /// The key a served L1 output of `rewrite` carries.
    fn rewrite_part_key(rewrite: &Rewrite) -> String {
        keys::reconstruct_rewrite_part_key(&rewrite.record, &rewrite.record.parts[0])
            .expect("part key")
    }

    /// A completion an older server wrote names no bucket, so what the
    /// request's rewrites superseded cannot be enumerated. HEAD still names
    /// input `a`, which the applying rewrite superseded, in an hour it
    /// retired, so no resolve serves it. An empty superseded set is no
    /// evidence here: both checks are unknown, HEAD's naming `a`, and so is
    /// the run.
    #[tokio::test]
    async fn a_completion_naming_no_bucket_never_verifies_a_stale_head() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_server_done(mem.as_ref()).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.a.entry(), fx.c.entry()],
            vec![H_OLD],
        )
        .await;

        let report = run(mem.clone()).await;

        assert_eq!(report.request.verdict, Verdict::Verified);
        assert_eq!(report.request.completion_buckets, 0);

        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (2, 0, 1, 1));
        assert!(served.findings.failed.is_empty());
        assert_eq!(served.findings.unknown.len(), 1, "{served:?}");
        assert_eq!(served.findings.unknown[0].key, None);
        assert!(
            served.findings.unknown[0]
                .reason
                .contains(NO_COMPLETION_BUCKET_REASON),
            "{served:?}"
        );

        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.head_present, Some(true));
        assert_eq!((head.parts_read, head.entries_checked), (1, 2));
        assert_eq!((head.applying_rewrites, head.superseded_objects), (0, 0));
        assert!(head.findings.failed.is_empty());
        // `a` overlaps the window in scope, so it is named; `c` lies outside
        // the window and clears.
        assert_eq!(head.findings.unknown.len(), 2, "{head:?}");
        assert_eq!(
            head.findings.unknown[0],
            Finding::unkeyed(NO_COMPLETION_BUCKET_REASON)
        );
        assert_eq!(head.findings.unknown[1].key, Some(fx.a.data_key.clone()));
        assert!(
            head.findings.unknown[1]
                .reason
                .contains(NO_COMPLETION_BUCKET_REASON),
            "{head:?}"
        );

        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // The same request with the bucket named fails naming `a`: the
        // fixture holds the evidence, only the completion's pointer to it
        // is missing.
        let named = store();
        let fx = seed(named.as_ref()).await;
        put_dreq(named.as_ref(), window()).await;
        put_done(named.as_ref(), &[H_OLD]).await;
        put_head(
            named.as_ref(),
            H_OTHER,
            vec![fx.a.entry(), fx.c.entry()],
            vec![H_OLD],
        )
        .await;
        let report = run(named).await;
        assert_eq!(keys_of(&report.head.findings.failed), vec![fx.a.data_key]);
        assert_eq!(report.exit_code, VERIFY_EXIT_FAILED);
    }

    /// With no bucket named, a served output of the applying rewrite is not
    /// cleared as rewritten: the clearing relies on the request's rewrites,
    /// and a later one may have superseded it. The served set is unknown
    /// naming the part, HEAD is unknown whether present or absent, and the
    /// run never verifies.
    #[tokio::test]
    async fn a_completion_naming_no_bucket_clears_no_rewrite_output() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_server_done(mem.as_ref()).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.rewrite.entry(), fx.c.entry()],
            Vec::new(),
        )
        .await;

        let report = run(mem.clone()).await;

        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (3, 0, 1, 1));
        assert!(served.findings.failed.is_empty());
        assert_eq!(
            keys_of(&served.findings.unknown),
            vec![rewrite_part_key(&fx.rewrite)]
        );
        assert_eq!(served.findings.unknown.len(), 2, "{served:?}");
        assert!(
            served
                .findings
                .unknown
                .iter()
                .all(|f| f.reason.contains(NO_COMPLETION_BUCKET_REASON)),
            "{served:?}"
        );
        assert_eq!(report.head.verdict, Verdict::Unknown);
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // The report and --json say how many buckets the completion named,
        // and why the checks are unknown.
        let mut text = Vec::new();
        write_verify_report(&mut text, &report, false).unwrap();
        let text = String::from_utf8(text).unwrap();
        assert!(text.contains("; 0 completion bucket(s); "), "{text}");
        assert!(
            text.contains(&format!("    UNKNOWN: {NO_COMPLETION_BUCKET_REASON}\n")),
            "{text}"
        );
        let mut json = Vec::new();
        write_verify_report(&mut json, &report, true).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(value["request"]["completion_buckets"], 0);
        assert_eq!(value["served_set"]["verdict"], "unknown");
        assert_eq!(value["head"]["verdict"], "unknown");
        assert_eq!(value["verdict"], "unknown");
        assert_eq!(value["exit_code"], VERIFY_EXIT_UNKNOWN);

        // With no HEAD at all, the HEAD check still does not verify.
        let mem = store();
        seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_server_done(mem.as_ref()).await;
        let report = run(mem).await;
        assert_eq!(report.head.head_present, Some(false));
        assert_eq!(report.head.verdict, Verdict::Unknown);
        assert_eq!(
            report.head.findings.unknown,
            vec![Finding::unkeyed(NO_COMPLETION_BUCKET_REASON)]
        );
        assert_eq!(report.served_set.verdict, Verdict::Unknown);
        assert_eq!(report.served_set.rewritten, 0);
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// The served-set counts as `(objects, rewritten, after, outside)`.
    fn counts(served: &ServedSetCheck) -> (u64, u64, u64, u64) {
        (
            served.objects_checked,
            served.rewritten,
            served.after_request,
            served.outside_window,
        )
    }

    /// The seeded fixture verified against a `.dreq` with `window`.
    async fn run_with_window(window: (i64, i64)) -> (Fixture, VerifyReport) {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        let report = run(mem).await;
        (fx, report)
    }

    /// A window with only a start bound has no end: `c`, whose events lie
    /// after the start, overlaps it and cannot be cleared. Reading the zero
    /// end as an end at 0 would clear `c` as outside and verify.
    #[tokio::test]
    async fn a_start_only_window_does_not_clear_later_objects() {
        let (fx, report) = run_with_window((hour_ns(H_OLD), 0)).await;
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (3, 1, 1, 0));
        assert_eq!(keys_of(&served.findings.unknown), vec![fx.c.data_key]);
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
        let mut text = Vec::new();
        write_verify_report(&mut text, &report, false).unwrap();
        let text = String::from_utf8(text).unwrap();
        assert!(
            text.contains(&format!("event window [{}, unbounded))", hour_ns(H_OLD))),
            "{text}"
        );

        // A start after every served event range clears both objects in scope.
        let (_, report) = run_with_window((hour_ns(H_OTHER) + 1_000, 0)).await;
        assert_eq!(report.served_set.verdict, Verdict::Verified);
        assert_eq!(counts(&report.served_set), (3, 0, 1, 2));
        assert_eq!(report.exit_code, VERIFY_EXIT_VERIFIED);
    }

    /// A window with only an end bound has no start: `c` is cleared when its
    /// events start at or after the end, and is unknown when they start
    /// before it.
    #[tokio::test]
    async fn an_end_only_window_clears_only_objects_at_or_after_its_end() {
        let (_, report) = run_with_window((0, hour_ns(H_OTHER))).await;
        assert_eq!(
            report.served_set.verdict,
            Verdict::Verified,
            "{:?}",
            report.served_set
        );
        assert_eq!(counts(&report.served_set), (3, 1, 1, 1));
        assert_eq!(report.exit_code, VERIFY_EXIT_VERIFIED);

        let (fx, report) = run_with_window((0, hour_ns(H_OTHER) + 15)).await;
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (3, 1, 1, 0));
        assert_eq!(keys_of(&served.findings.unknown), vec![fx.c.data_key]);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// A `.dreq` with neither bound covers every event time: nothing is
    /// cleared as outside the window.
    #[tokio::test]
    async fn a_window_with_neither_bound_clears_nothing_as_outside() {
        let (fx, report) = run_with_window((0, 0)).await;
        assert!(report.request.dreq_present);
        assert_eq!(report.request.window_start_ns, None);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (3, 1, 1, 0));
        assert_eq!(keys_of(&served.findings.unknown), vec![fx.c.data_key]);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// An in-scope L0 object whose stored event bounds are 0/0 says nothing
    /// about its rows, so it is unknown, never cleared as outside a window
    /// that starts after 0.
    #[tokio::test]
    async fn stored_zero_event_bounds_are_never_cleared_as_outside() {
        let mem = store();
        let a = put_l0(mem.as_ref(), H_OLD, 0xA1, 1, hour_ns(H_OLD) + 10).await;
        let b = put_l0(mem.as_ref(), H_OLD, 0xA2, 2, hour_ns(H_OLD) + 20).await;
        let zero = put_l0_at(mem.as_ref(), SHARD, H_OTHER, 0xC1, 1, (0, 0)).await;
        put_rewrite(mem.as_ref(), H_OLD, &[&a, &b], None, &[REQUEST]).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;

        let report = run(mem).await;

        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (2, 1, 0, 0));
        assert_eq!(keys_of(&served.findings.unknown), vec![zero.data_key]);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// The outside-window rule on its own: a zero bound is no limit, and
    /// stored bounds of 0/0 or a min above the max are never outside.
    #[test]
    fn outside_window_treats_zero_as_unbounded_and_unusable_bounds_as_overlapping() {
        let request = |start: i64, end: i64| ErasureRequest {
            window_start_ns: start,
            window_end_ns: end,
            ..ErasureRequest::default()
        };
        // Start only: before the start is outside, at or after it is not.
        assert!(outside_window(10, 99, &request(100, 0)));
        assert!(!outside_window(10, 100, &request(100, 0)));
        assert!(!outside_window(1_000, 2_000, &request(100, 0)));
        // End only: at or after the end is outside, before it is not.
        assert!(outside_window(200, 300, &request(0, 200)));
        assert!(!outside_window(10, 199, &request(0, 200)));
        // Both bounds, and neither.
        assert!(outside_window(200, 300, &request(100, 200)));
        assert!(!outside_window(150, 300, &request(100, 200)));
        assert!(!outside_window(1, 2, &request(0, 0)));
        // Unusable stored bounds.
        assert!(!outside_window(0, 0, &request(100, 200)));
        assert!(!outside_window(300, 250, &request(100, 200)));
    }

    /// With no provisioning record, `--shards 1` is trusted only as far as
    /// HEAD and the completion agree with it. A HEAD entry in shard 1, a HEAD
    /// shard count of 2, or a completion bucket in shard 1 each mean the
    /// resolve skipped a shard, so the served set is unknown.
    #[tokio::test]
    async fn a_shard_at_or_above_the_given_shard_count_does_not_verify() {
        // HEAD names `e` in shard 1, outside the window, so HEAD's own entry
        // clears. `f`, in shard 1 above HEAD's watermark and inside the
        // window, is served only through a listing of shard 1, which a resolve
        // over one shard never makes.
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        let e = put_l0_at(
            mem.as_ref(),
            1,
            H_OTHER,
            0xE1,
            1,
            (hour_ns(H_OTHER) + 10, hour_ns(H_OTHER) + 20),
        )
        .await;
        put_l0_at(
            mem.as_ref(),
            1,
            H_OTHER + 1,
            0xF1,
            1,
            (hour_ns(H_OLD) + 40, hour_ns(H_OLD) + 50),
        )
        .await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.rewrite.entry(), fx.c.entry(), e.entry()],
            Vec::new(),
        )
        .await;
        let report = run(mem).await;
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(served.shard_count, Some(1));
        assert_eq!(counts(served), (4, 1, 1, 2));
        assert!(served.findings.failed.is_empty());
        assert_eq!(served.findings.unknown.len(), 1, "{served:?}");
        assert_eq!(
            served.findings.unknown[0].reason,
            "the resolve ran over 1 shard(s), but HEAD names an entry in shard 1"
        );
        assert_eq!(report.head.verdict, Verdict::Verified);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // HEAD records two shards.
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head_with_shards(
            mem.as_ref(),
            H_OTHER,
            vec![fx.rewrite.entry(), fx.c.entry()],
            Vec::new(),
            2,
        )
        .await;
        let report = run(mem).await;
        assert_eq!(
            report.served_set.verdict,
            Verdict::Unknown,
            "{:?}",
            report.served_set
        );
        // The resolve itself refuses a HEAD whose shard count differs; the
        // cross-check names the gap as well.
        let reasons: Vec<&str> = report
            .served_set
            .findings
            .unknown
            .iter()
            .map(|f| f.reason.as_str())
            .collect();
        assert!(
            reasons
                .contains(&"the resolve ran over 1 shard(s), but HEAD records a shard count of 2"),
            "{reasons:?}"
        );
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // The completion names a bucket in shard 1; no HEAD.
        let mem = store();
        seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done_in(mem.as_ref(), &[(SHARD, H_OLD), (1, H_OLD)]).await;
        let report = run(mem).await;
        assert_eq!(
            report.served_set.verdict,
            Verdict::Unknown,
            "{:?}",
            report.served_set
        );
        assert_eq!(
            report.served_set.findings.unknown[0].reason,
            "the resolve ran over 1 shard(s), but the completion names shard 1"
        );
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// `run` against `mem` behind a FaultStore with `rule`; returns the
    /// report and how many permanent faults fired on `op`.
    async fn run_faulted(mem: Arc<MemoryStore>, rule: Rule, op: Op) -> (VerifyReport, u64) {
        let faulty = Arc::new(FaultStore::new(mem, FaultPlan::empty().with_rule(rule)));
        let report = verify(
            faulty.clone(),
            TENANT,
            SignalArg::Metrics,
            REQUEST,
            Some(1),
            NOW_NS,
        )
        .await;
        (report, faulty.fault_count(op, FaultKind::Permanent))
    }

    /// With no HEAD, a failed LIST of the completion's bucket leaves the
    /// superseded set short. Only the gather's LIST (the first under that
    /// prefix) fails, so the resolve still runs; the served set reports the
    /// failure and the run exits could-not-read.
    #[tokio::test]
    async fn a_failed_bucket_list_with_no_head_is_could_not_read() {
        let mem = store();
        seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        let prefix =
            keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Metrics, SHARD, H_OLD).unwrap();
        let rule = Rule::new(Op::List, ScriptedFault::Permanent("injected".into()))
            .with_key_contains(prefix.clone())
            .with_occurrence(ravel_object_store::fault::Occurrence::Nth(1));

        let (report, fired) = run_faulted(mem, rule, Op::List).await;

        assert_eq!(fired, 1);
        let head = &report.head;
        assert_eq!(head.head_present, Some(false));
        assert_eq!(head.verdict, Verdict::CouldNotRead, "{head:?}");
        assert_eq!(head.findings.unknown.len(), 1, "{head:?}");
        assert!(
            head.findings.unknown[0]
                .reason
                .starts_with(&format!("shard {SHARD} hour {H_OLD}: ")),
            "{head:?}"
        );
        assert_eq!(keys_of(&head.findings.could_not_read), Vec::<String>::new());
        assert_eq!(head.findings.could_not_read.len(), 1, "{head:?}");
        assert!(
            head.findings.could_not_read[0]
                .reason
                .starts_with(&format!("failed to list {prefix}")),
            "{head:?}"
        );
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::CouldNotRead, "{served:?}");
        assert_eq!(served.objects_checked, 3);
        assert_eq!(served.findings.could_not_read.len(), 1, "{served:?}");
        assert!(
            served.findings.could_not_read[0]
                .reason
                .starts_with(&format!("failed to list {prefix}")),
            "{served:?}"
        );
        assert_eq!(report.verdict, Verdict::CouldNotRead);
        assert_eq!(report.exit_code, VERIFY_EXIT_COULD_NOT_READ);
    }

    /// A failed GET of HEAD, and of a snapshot part HEAD names, each exit
    /// could-not-read.
    #[tokio::test]
    async fn a_failed_head_or_part_get_is_could_not_read() {
        for pattern in ["/HEAD".to_string(), ".csnap".to_string()] {
            let mem = store();
            let fx = seed(mem.as_ref()).await;
            put_dreq(mem.as_ref(), window()).await;
            put_done(mem.as_ref(), &[H_OLD]).await;
            put_head(
                mem.as_ref(),
                H_OTHER,
                vec![fx.rewrite.entry(), fx.c.entry()],
                Vec::new(),
            )
            .await;
            let rule = Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                .with_key_contains(pattern.clone());

            let (report, fired) = run_faulted(mem, rule, Op::Get).await;

            assert!(fired >= 1, "{pattern}: no fault fired");
            assert_eq!(report.head.verdict, Verdict::CouldNotRead, "{pattern}");
            assert_eq!(report.verdict, Verdict::CouldNotRead, "{pattern}");
            assert_eq!(report.exit_code, VERIFY_EXIT_COULD_NOT_READ, "{pattern}");
        }
    }

    /// A request read failure decides alone only when the other checks did
    /// not run; once they ran, a failed check still wins, so a superseded
    /// object still served exits 4 even when the `.dreq` GET failed.
    #[test]
    fn a_request_read_failure_does_not_hide_a_failed_check() {
        use Verdict::{CouldNotRead, Failed, NotRun, Pending, Unknown, Verified};
        assert_eq!(overall_verdict(CouldNotRead, NotRun, NotRun), CouldNotRead);
        assert_eq!(overall_verdict(CouldNotRead, Failed, Verified), Failed);
        assert_eq!(overall_verdict(CouldNotRead, Verified, Failed), Failed);
        assert_eq!(
            overall_verdict(CouldNotRead, Verified, Verified),
            CouldNotRead
        );
        assert_eq!(
            overall_verdict(CouldNotRead, Unknown, Verified),
            CouldNotRead
        );
        assert_eq!(overall_verdict(Pending, Failed, Failed), Pending);
        assert_eq!(overall_verdict(Verified, Verified, Verified), Verified);
    }

    /// An hour the completion can name besides `H_OLD`, in scope (before the
    /// acknowledgement).
    const H_MID: u32 = H_OLD + 2;

    fn reasons(findings: &[Finding]) -> Vec<&str> {
        findings.iter().map(|f| f.reason.as_str()).collect()
    }

    /// The completion names `H_OLD`, where no rewrite record applied the
    /// request, so what the request's rewrites superseded there is unknown.
    /// The only served object, `d`, was ingested after the request, and there
    /// is no HEAD. The served set clears `d`; the HEAD check has no evidence
    /// that HEAD names none of what the rewrites superseded, so it is unknown
    /// and the run exits 3.
    #[tokio::test]
    async fn an_incomplete_bucket_with_no_head_reads_head_unknown() {
        let mem = store();
        put_l0(mem.as_ref(), H_AFTER, 0xD1, 1, hour_ns(H_OLD) + 30).await;
        put_done(mem.as_ref(), &[H_OLD]).await;

        let report = run(mem).await;

        assert_eq!(report.request.verdict, Verdict::Verified);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Verified, "{served:?}");
        assert_eq!(counts(served), (1, 0, 1, 0));
        let head = &report.head;
        assert_eq!(head.head_present, Some(false));
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert!(head.findings.failed.is_empty());
        assert!(head.findings.could_not_read.is_empty());
        assert_eq!(head.findings.unknown.len(), 1, "{head:?}");
        assert_eq!(head.findings.unknown[0].key, None);
        assert!(
            head.findings.unknown[0]
                .reason
                .starts_with(&format!("shard {SHARD} hour {H_OLD}: ")),
            "{head:?}"
        );
        assert!(
            head.findings.unknown[0]
                .reason
                .contains("no rewrite record there applied the request"),
            "{head:?}"
        );
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// `H_OLD` holds the applying rewrite and a second rewrite record that
    /// does not decode, so its superseded set is incomplete even though one
    /// rewrite there applied the request. The applying rewrite's output is
    /// served and named by HEAD: neither check may clear it as rewritten,
    /// since the undecodable record may be a later rewrite that superseded it.
    #[tokio::test]
    async fn an_undecodable_rewrite_record_beside_an_applying_one_reads_unknown() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        let mut other = fx.rewrite.record.clone();
        other.input_set_hash = vec![7u8; 32];
        let corrupt_key = keys::rewrite_record_key_for(&other).unwrap();
        mem.put(
            &corrupt_key,
            Bytes::from_static(b"\x01\x02"),
            PutOptions::default(),
        )
        .await
        .unwrap();
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.rewrite.entry(), fx.c.entry()],
            Vec::new(),
        )
        .await;

        let report = run(mem).await;

        assert_eq!(report.request.verdict, Verdict::Verified);
        assert_eq!(report.head.applying_rewrites, 1);
        let output = rewrite_part_key(&fx.rewrite);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (3, 0, 1, 1));
        assert!(served.findings.failed.is_empty());
        assert_eq!(keys_of(&served.findings.unknown), vec![output.clone()]);
        assert_eq!(served.findings.unknown.len(), 2, "{served:?}");
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.head_present, Some(true));
        assert!(head.findings.failed.is_empty());
        assert_eq!(head.findings.unknown.len(), 2, "{head:?}");
        assert_eq!(head.findings.unknown[0].key, None);
        assert!(
            head.findings.unknown[0]
                .reason
                .starts_with(&format!("shard {SHARD} hour {H_OLD}: ")),
            "{head:?}"
        );
        assert_eq!(head.findings.unknown[1].key, Some(output));
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// The completion names `H_OLD`, whose superseded set is complete with
    /// exactly one rewritten output, and `H_MID`, where no rewrite applied
    /// the request and L0 `g` with events in the window is served. Only
    /// `H_MID` reads unknown: `H_OLD`'s output still counts as rewritten and
    /// no finding names `H_OLD`.
    #[tokio::test]
    async fn only_the_incomplete_bucket_of_two_reads_unknown() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        let g = put_l0(mem.as_ref(), H_MID, 0xB1, 1, hour_ns(H_OLD) + 40).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD, H_MID]).await;
        let mid = format!("shard {SHARD} hour {H_MID}: ");
        let old = format!("hour {H_OLD}");

        let report = run(mem.clone()).await;

        assert_eq!(report.request.verdict, Verdict::Verified);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (4, 1, 1, 1));
        assert!(served.findings.failed.is_empty());
        assert_eq!(keys_of(&served.findings.unknown), vec![g.data_key.clone()]);
        assert_eq!(served.findings.unknown.len(), 2, "{served:?}");
        let unkeyed: Vec<&Finding> = served
            .findings
            .unknown
            .iter()
            .filter(|f| f.key.is_none())
            .collect();
        assert_eq!(unkeyed.len(), 1, "{served:?}");
        assert!(unkeyed[0].reason.starts_with(&mid), "{served:?}");
        assert!(
            reasons(&served.findings.unknown)
                .iter()
                .all(|r| !r.contains(&old)),
            "{served:?}"
        );
        let head = &report.head;
        assert_eq!(head.head_present, Some(false));
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.findings.unknown.len(), 1, "{head:?}");
        assert!(
            head.findings.unknown[0].reason.starts_with(&mid),
            "{head:?}"
        );
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // With a HEAD naming both buckets' objects, `H_OLD`'s output clears
        // and `g` does not.
        put_head(
            mem.as_ref(),
            H_MID,
            vec![fx.rewrite.entry(), fx.c.entry(), g.entry()],
            Vec::new(),
        )
        .await;
        let report = run(mem).await;
        assert_eq!(report.served_set.rewritten, 1, "{:?}", report.served_set);
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.entries_checked, 3);
        assert_eq!(keys_of(&head.findings.unknown), vec![g.data_key.clone()]);
        assert_eq!(head.findings.unknown.len(), 2, "{head:?}");
        assert!(
            reasons(&head.findings.unknown)
                .iter()
                .all(|r| !r.contains(&old)),
            "{head:?}"
        );
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// `H_OTHER` is in scope but the completion does not name it, so its
    /// rewrite records were never listed. A HEAD entry there whose events
    /// overlap the window reads unknown; one whose events lie outside the
    /// window still clears, and with only that one HEAD verifies.
    #[tokio::test]
    async fn an_unlisted_bucket_clears_only_out_of_window_head_entries() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        let h = put_l0(mem.as_ref(), H_OTHER, 0xB2, 1, hour_ns(H_OLD) + 50).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.rewrite.entry(), fx.c.entry(), h.entry()],
            Vec::new(),
        )
        .await;

        let report = run(mem).await;

        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (4, 1, 1, 1));
        assert_eq!(keys_of(&served.findings.unknown), vec![h.data_key.clone()]);
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.entries_checked, 3);
        assert!(head.findings.failed.is_empty());
        assert_eq!(keys_of(&head.findings.unknown), vec![h.data_key.clone()]);
        assert_eq!(head.findings.unknown.len(), 1, "{head:?}");
        assert!(
            head.findings.unknown[0]
                .reason
                .contains(&format!("does not name shard {SHARD} hour {H_OTHER}")),
            "{head:?}"
        );
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);

        // Without `h`, `c` alone in the unlisted bucket clears as outside the
        // window.
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![fx.rewrite.entry(), fx.c.entry()],
            Vec::new(),
        )
        .await;
        let report = run(mem).await;
        assert_eq!(report.head.verdict, Verdict::Verified, "{:?}", report.head);
        assert_eq!(report.head.entries_checked, 2);
        assert_eq!(report.served_set.verdict, Verdict::Verified);
        assert_eq!(report.exit_code, VERIFY_EXIT_VERIFIED);
    }

    /// A `.dreq` under this request's key that names another tenant, or
    /// another signal, is refused: the request check is unknown naming the
    /// `.dreq`, its window is not used, and the run exits 3.
    #[tokio::test]
    async fn a_dreq_naming_another_tenant_or_signal_is_refused() {
        let dreq_key = keys::erasure_request_key(&tenant_hash(), Signal::Metrics, REQUEST).unwrap();
        for (tenant, signal) in [
            (TenantId::new("other-tenant").hash(), Signal::Metrics),
            (tenant_hash(), Signal::Logs),
        ] {
            let mem = store();
            seed(mem.as_ref()).await;
            put_done(mem.as_ref(), &[H_OLD]).await;
            let record = ErasureRequest {
                format_version: erasure::FORMAT_VERSION,
                tenant_hash: tenant.0.to_vec(),
                signal: ravel_commit::signal::to_proto(signal) as i32,
                request_id: REQUEST.to_string(),
                created_unix_ns: ACK_NS,
                predicate: vec![ErasurePredicateMatcher {
                    key: "user_id".to_string(),
                    value: "u123".to_string(),
                }],
                window_start_ns: window().0,
                window_end_ns: window().1,
                reason: String::new(),
            };
            mem.put(
                &dreq_key,
                erasure::encode_request(&record),
                PutOptions::default(),
            )
            .await
            .unwrap();

            let report = run(mem).await;

            let request = &report.request;
            assert_eq!(request.verdict, Verdict::Unknown, "{signal:?}: {request:?}");
            assert_eq!(request.state, RequestRecordState::Completed);
            assert!(!request.dreq_present, "{signal:?}");
            assert_eq!(request.window_start_ns, None, "{signal:?}");
            assert_eq!(keys_of(&request.findings.unknown), vec![dreq_key.clone()]);
            assert_eq!(
                request.findings.unknown[0].reason,
                "the request record names another tenant, signal or request id than its key"
            );
            // Without the window `c` overlaps, so the served set cannot
            // clear it either.
            assert_eq!(report.served_set.verdict, Verdict::Unknown, "{signal:?}");
            assert_eq!(report.served_set.outside_window, 0, "{signal:?}");
            assert_eq!(report.head.verdict, Verdict::Verified, "{signal:?}");
            assert_eq!(report.verdict, Verdict::Unknown);
            assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
        }
    }

    /// The input-set hash byte of compaction P, whose record the sweep removed.
    const SWEPT: u8 = 0x5e;

    /// The key of compaction record P in `hour`, which the store does not hold:
    /// the superseded-input sweep deleted it after the protection horizon.
    fn swept_compaction_key(hour: u32) -> String {
        keys::compaction_record_key(
            &tenant_hash(),
            Signal::Metrics,
            SHARD,
            hour,
            &hex::encode([SWEPT; 8]),
        )
        .unwrap()
    }

    /// Rewrite R in `hour`, which applied the request over compaction P; P's
    /// record, its parts and its inputs are gone, as the sweep leaves them.
    async fn put_swept_rewrite(store: &dyn ObjectStoreBackend, hour: u32) -> Rewrite {
        put_rewrite(
            store,
            hour,
            &[],
            Some(&swept_compaction_key(hour)),
            &[REQUEST],
        )
        .await
    }

    /// A HEAD entry for part 0 of P, with events inside the window.
    fn swept_part_entry(hour: u32) -> SnapshotEntry {
        SnapshotEntry {
            level: 1,
            shard: SHARD,
            ingest_hour_bucket: hour,
            writer_id: vec![SWEPT; 32],
            writer_epoch: 0,
            writer_seq: 0,
            content_hash: vec![0x11; 32],
            object_size: 10,
            min_event_ts_ns: hour_ns(hour) + 100,
            max_event_ts_ns: hour_ns(hour) + 200,
            sample_count: 1,
            series_count: 1,
            segment_format_version: u32::from(ravel_segment::VERSION_V7),
            created_unix_ns: ACK_NS - NS,
            declared_column_stats: Vec::new(),
        }
    }

    fn display_key(entry: &SnapshotEntry) -> String {
        let id = object_id_of_entry(entry).unwrap();
        entry_display_key(&tenant_hash(), Signal::Metrics, &id, entry)
    }

    /// Compaction P, then rewrite R applying the request with P as its
    /// superseded record; after the protection horizon the sweep deleted P's
    /// record and HEAD names only R's output. The store is erased, and it
    /// verifies: the chain ends at P below R, so the bucket is truncated, not
    /// short, and R's output clears in both checks.
    #[tokio::test]
    async fn swept_old_end_still_verifies() {
        let mem = store();
        let r = put_swept_rewrite(mem.as_ref(), H_OLD).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(mem.as_ref(), H_OLD, vec![r.entry()], Vec::new()).await;

        let report = run(mem).await;

        assert_eq!(report.request.verdict, Verdict::Verified);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Verified, "{served:?}");
        assert_eq!(counts(served), (1, 1, 0, 0));
        assert_eq!(served.findings, Findings::default());
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Verified, "{head:?}");
        assert_eq!(head.head_present, Some(true));
        assert_eq!((head.parts_read, head.entries_checked), (1, 1));
        assert_eq!(head.applying_rewrites, 1);
        assert_eq!(head.superseded_objects, 0);
        assert_eq!(head.findings, Findings::default());
        assert_eq!(report.verdict, Verdict::Verified);
        assert_eq!(report.exit_code, VERIFY_EXIT_VERIFIED);
    }

    /// The swept store of [`swept_old_end_still_verifies`] with HEAD still
    /// naming P's part, in scope and in the window, beside R's output. P's
    /// part is no output of R or of a record above R, so in the truncated
    /// bucket it reads unknown in both checks while R's output clears; the
    /// bucket itself gets no unknown of its own.
    #[tokio::test]
    async fn a_swept_bucket_whose_head_names_a_stale_part_reads_unknown() {
        let mem = store();
        let r = put_swept_rewrite(mem.as_ref(), H_OLD).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        let stale = swept_part_entry(H_OLD);
        put_head(
            mem.as_ref(),
            H_OLD,
            vec![r.entry(), stale.clone()],
            Vec::new(),
        )
        .await;

        let report = run(mem).await;

        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.entries_checked, 2);
        assert!(head.findings.failed.is_empty());
        assert!(head.findings.could_not_read.is_empty());
        assert_eq!(keys_of(&head.findings.unknown), vec![display_key(&stale)]);
        assert_eq!(head.findings.unknown.len(), 1, "{head:?}");
        let reason = &head.findings.unknown[0].reason;
        assert!(reason.contains("the sweep removed"), "{reason}");
        assert!(reason.contains(&swept_compaction_key(H_OLD)), "{reason}");
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (2, 1, 0, 0));
        assert_eq!(served.findings.unknown.len(), 1, "{served:?}");
        assert!(served.findings.unknown[0].key.is_some(), "{served:?}");
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// R1 applied the request over raw inputs; R2, which also applied it,
    /// names M as its superseded record, and M is gone while R1 is present.
    /// The sweep deletes a chain's records oldest first, so a record gone
    /// above R1 is no sweep's work: the bucket's gap is strict, HEAD gets one
    /// unknown for the bucket and R2's output, which HEAD names, is not
    /// counted rewritten.
    #[tokio::test]
    async fn a_missing_record_above_an_applying_rewrite_reads_the_bucket_unknown() {
        let mem = store();
        let fx = seed(mem.as_ref()).await;
        let m = keys::rewrite_record_key(
            &tenant_hash(),
            Signal::Metrics,
            SHARD,
            H_OLD,
            &hex::encode([0x6d; 8]),
        )
        .unwrap();
        let r2 = put_rewrite(mem.as_ref(), H_OLD, &[], Some(&m), &[REQUEST]).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(
            mem.as_ref(),
            H_OTHER,
            vec![r2.entry(), fx.c.entry()],
            Vec::new(),
        )
        .await;

        let report = run(mem).await;

        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.applying_rewrites, 2);
        assert!(head.findings.failed.is_empty());
        assert!(head.findings.could_not_read.is_empty());
        assert_eq!(head.findings.unknown.len(), 2, "{head:?}");
        assert_eq!(head.findings.unknown[0].key, None);
        let reason = &head.findings.unknown[0].reason;
        assert!(
            reason.starts_with(&format!("shard {SHARD} hour {H_OLD}: ")),
            "{reason}"
        );
        assert!(reason.contains(&format!("{m} may sit above")), "{reason}");
        assert_eq!(keys_of(&head.findings.unknown), vec![rewrite_part_key(&r2)]);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (3, 0, 1, 1));
        assert_eq!(report.verdict, Verdict::Unknown);
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// The swept store, but the GET of P fails other than not-found: that is
    /// no evidence the sweep removed P, so the bucket's gap is strict. HEAD
    /// gets the bucket's unknown and the read failure, R's output is not
    /// counted rewritten, and the run exits could-not-read.
    #[tokio::test]
    async fn a_failed_read_at_the_old_end_is_not_truncation() {
        let mem = store();
        let r = put_swept_rewrite(mem.as_ref(), H_OLD).await;
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(mem.as_ref(), H_OLD, vec![r.entry()], Vec::new()).await;
        let p = swept_compaction_key(H_OLD);
        let rule = Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
            .with_key_contains(p.clone());

        let (report, fired) = run_faulted(mem, rule, Op::Get).await;

        assert!(fired >= 1, "no fault fired");
        let head = &report.head;
        assert_eq!(head.verdict, Verdict::CouldNotRead, "{head:?}");
        assert_eq!(keys_of(&head.findings.could_not_read), vec![p.clone()]);
        assert_eq!(head.findings.unknown.len(), 2, "{head:?}");
        assert_eq!(head.findings.unknown[0].key, None);
        assert_eq!(keys_of(&head.findings.unknown), vec![rewrite_part_key(&r)]);
        assert!(
            head.findings.unknown[0]
                .reason
                .contains(&format!("{p} could not be read")),
            "{head:?}"
        );
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::CouldNotRead, "{served:?}");
        assert_eq!(counts(served), (1, 0, 0, 0));
        assert_eq!(report.verdict, Verdict::CouldNotRead);
        assert_eq!(report.exit_code, VERIFY_EXIT_COULD_NOT_READ);
    }

    /// The swept store beside a listed rewrite record that does not decode:
    /// a listed record that cannot be read is a strict gap however the
    /// applying chain ends, so HEAD reads the bucket unknown and the run
    /// exits 3.
    #[tokio::test]
    async fn an_undecodable_record_beside_a_swept_chain_reads_the_bucket_unknown() {
        let mem = store();
        let r = put_swept_rewrite(mem.as_ref(), H_OLD).await;
        let mut other = r.record.clone();
        other.input_set_hash = vec![7u8; 32];
        let corrupt_key = keys::rewrite_record_key_for(&other).unwrap();
        mem.put(
            &corrupt_key,
            Bytes::from_static(b"\x01\x02"),
            PutOptions::default(),
        )
        .await
        .unwrap();
        put_dreq(mem.as_ref(), window()).await;
        put_done(mem.as_ref(), &[H_OLD]).await;
        put_head(mem.as_ref(), H_OLD, vec![r.entry()], Vec::new()).await;

        let report = run(mem).await;

        let head = &report.head;
        assert_eq!(head.verdict, Verdict::Unknown, "{head:?}");
        assert_eq!(head.findings.unknown.len(), 2, "{head:?}");
        assert_eq!(head.findings.unknown[0].key, None);
        assert!(
            head.findings.unknown[0].reason.contains(&corrupt_key),
            "{head:?}"
        );
        assert_eq!(keys_of(&head.findings.unknown), vec![rewrite_part_key(&r)]);
        let served = &report.served_set;
        assert_eq!(served.verdict, Verdict::Unknown, "{served:?}");
        assert_eq!(counts(served), (1, 0, 0, 0));
        assert_eq!(report.exit_code, VERIFY_EXIT_UNKNOWN);
    }

    /// In a gap bucket, strict (the completion does not name it) or
    /// truncated (its applying chain ends at a swept record), a HEAD entry
    /// with events in the window is in scope when its hour opened no later
    /// than the acknowledgement plus the allowance: at exactly that instant it
    /// reads unknown, one nanosecond earlier acknowledgement puts it after the
    /// scope and it clears.
    #[tokio::test]
    async fn a_gap_bucket_entry_clears_only_when_its_hour_opened_after_the_scope() {
        const H_B: u32 = H_OLD + 30;
        let allowance = CompactorConfig::default().clock_skew_allowance_ns;
        assert!(allowance > 0);
        for truncated in [false, true] {
            for (requested, in_scope) in [
                (hour_ns(H_B) - allowance, true),
                (hour_ns(H_B) - allowance - 1, false),
            ] {
                let label = format!("truncated={truncated} requested={requested}");
                let mem = store();
                let stale = put_l0(mem.as_ref(), H_B, 0xB1, 1, hour_ns(H_OLD) + 30).await;
                let mut entries = vec![stale.entry()];
                if truncated {
                    let r = put_swept_rewrite(mem.as_ref(), H_B).await;
                    entries.push(r.entry());
                    put_done_acknowledged(mem.as_ref(), &[(SHARD, H_B)], requested).await;
                } else {
                    let fx = seed(mem.as_ref()).await;
                    entries.push(fx.rewrite.entry());
                    put_done_acknowledged(mem.as_ref(), &[(SHARD, H_OLD)], requested).await;
                }
                put_head(mem.as_ref(), H_B, entries, Vec::new()).await;

                let report = run(mem).await;

                let head = &report.head;
                assert_eq!(head.entries_checked, 2, "{label}: {head:?}");
                assert!(head.findings.failed.is_empty(), "{label}: {head:?}");
                assert!(head.findings.could_not_read.is_empty(), "{label}: {head:?}");
                if in_scope {
                    assert_eq!(head.verdict, Verdict::Unknown, "{label}: {head:?}");
                    assert_eq!(
                        keys_of(&head.findings.unknown),
                        vec![stale.data_key.clone()],
                        "{label}"
                    );
                    assert_eq!(head.findings.unknown.len(), 1, "{label}: {head:?}");
                } else {
                    assert_eq!(head.verdict, Verdict::Verified, "{label}: {head:?}");
                    assert_eq!(head.findings, Findings::default(), "{label}");
                }
            }
        }
    }
}
