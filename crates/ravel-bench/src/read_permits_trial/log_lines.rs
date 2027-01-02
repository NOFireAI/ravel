//! The log lines of the logs fixture and of the logs writes.

use crate::metrics_gen::mix;

/// The text the logs query counts lines by.
pub const WORD: &str = "timeout";
/// Hosts every service runs on.
const HOSTS: u64 = 4;
const SEED: u64 = 5_985;

const DEBUG: (u8, &str) = (5, "DEBUG");
const INFO: (u8, &str) = (9, "INFO");
const WARN: (u8, &str) = (13, "WARN");
const ERROR: (u8, &str) = (17, "ERROR");

/// Service, severity and text. A name in braces stands for a value drawn for
/// each line ([`push_value`]).
#[rustfmt::skip]
const TEMPLATES: [(&str, (u8, &str), &str); 30] = [
    ("gateway", INFO, "{ip} - {user} \"GET /api/v2/orders/{num}/items?page={small}&limit=50 HTTP/1.1\" 200 {num} \"https://shop.example.com/account\" \"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36\" rt={ms} req={hex}"),
    ("gateway", INFO, "{ip} - {user} \"POST /api/v2/cart/{hex}/checkout HTTP/1.1\" 201 {num} \"https://shop.example.com/cart\" \"okhttp/4.12.0 (Android 14; Pixel 8)\" rt={ms} upstream=checkout-{small} req={hex}"),
    ("gateway", WARN, "upstream request timeout after {ms}ms: route=/api/v2/search cluster=search-{small} attempt={small} retries_left=2 client={ip} user={user} req={hex}, returning 504 to the client"),
    ("checkout", INFO, "order {num} placed by {user}: 3 items, total {num}.{small} EUR, payment intent pi_{hex}, warehouse wh-{small}, reserved stock in {ms}ms and published event order.created to partition {small}"),
    ("checkout", WARN, "payment provider answered slowly for intent pi_{hex}: {ms}ms, threshold 800ms, customer {user}, order {num}; the circuit breaker stays closed with {small} slow calls in the last 60s window"),
    ("checkout", ERROR, "failed to confirm order {num} for {user}: rpc error: code = DeadlineExceeded desc = context timeout while waiting for inventory-{small} at {ip}:8443 after {ms}ms, trace={hex}"),
    ("inventory", INFO, "reserved {small} units of sku SKU-{num} in warehouse wh-{small} for order {num}, remaining={num}, lock held {ms}ms, transaction {hex} committed on primary db-{small}.internal"),
    ("inventory", DEBUG, "cache lookup for sku SKU-{num}: miss in the local tier, hit in redis-{small}.cache.internal:6379 after {ms}us, ttl={num}s, key=inv:{hex}, serialized value of {num} bytes decoded"),
    ("inventory", WARN, "row lock timeout on table stock_levels, statement UPDATE stock_levels SET qty = qty - {small} WHERE sku = 'SKU-{num}', waited {ms}ms behind transaction {hex}, retrying on db-{small}"),
    ("search", INFO, "query \"winter jacket size {small}\" for {user} matched {num} documents on {small} shards in {ms}ms, rescored the top 200, returned page {small}, index=products_v{small}, request {hex}"),
    ("search", DEBUG, "segment merge finished on shard {small}: merged {small} segments holding {num} documents into segment _{hex} of {num} KiB in {ms}ms, deletes reclaimed {num}, throttled for {ms}ms"),
    ("search", ERROR, "shard {small} of products_v{small} failed on node {ip}:9300: EsRejectedExecutionException[rejected execution of search task {num}, queue capacity 1000, active threads 13, completed tasks {num}], request {hex}"),
    ("auth", INFO, "issued access token for {user} from {ip}: client=web-shop scope=\"openid profile orders\" session={hex} expires_in=3600 mfa=totp key=rsa-{small}, login took {ms}ms across {small} directory calls"),
    ("auth", WARN, "rejected login for {user} from {ip}: invalid credentials, attempt {small} of 5 within 15 minutes, next attempt is delayed by {ms}ms, device fingerprint {hex} has not been seen on this account"),
    ("auth", ERROR, "directory bind to ldap-{small}.corp.internal:636 ended in a read timeout after {ms}ms for uid={user}, falling back to ldap-{small}, pool has {small} idle connections, correlation id {hex}"),
    ("billing", INFO, "invoice INV-{num} for account {num} rendered as PDF in {ms}ms: 12 lines, total {num}.{small} EUR, VAT {small}%, stored at s3://billing-archive/2026/{hex}.pdf and queued for {user}@example.com"),
    ("billing", DEBUG, "ledger batch {hex} balanced: {num} debits and {num} credits over {small} accounts, difference 0.00, posted to period 2026-11 in {ms}ms by worker billing-worker-{small} on {ip}"),
    ("billing", ERROR, "charge ch_{hex} declined for account {num}: card_declined (insufficient_funds), amount {num}.{small} EUR, dunning step {small} scheduled, customer {user} notified by mail after {ms}ms"),
    ("shipping", INFO, "label created for parcel PX{num} of order {num}: carrier=DHL service=express zone={small} weight={small}.4kg, rate call took {ms}ms, label {hex}.zpl sent to printer station-{small} on {ip}"),
    ("shipping", INFO, "tracking update for parcel PX{num}: status=IN_TRANSIT facility=LEJ hub {small}, scanned by handheld {hex}, estimated delivery moved by {small} hours, webhook to {user} answered 200 in {ms}ms"),
    ("shipping", WARN, "carrier API at {ip}:443 hit a connect timeout, attempt {small} of 4 for parcel PX{num}, backing off for {ms}ms before the next attempt, request id {hex}, queue depth is {num} parcels"),
    ("mailer", INFO, "delivered message {hex}@mail.example.com to {user}@example.com through smtp-{small}.internal: 250 2.0.0 OK, template order_confirmation_v{small}, size {num} bytes, queued {ms}ms, relay {ip}"),
    ("mailer", WARN, "soft bounce for {user}@example.com: 452 4.2.2 mailbox full, message {hex} deferred for {num} seconds, attempt {small} of 8, relay smtp-{small}.internal [{ip}], campaign weekly_digest"),
    ("mailer", ERROR, "template render failed for message {hex}: undefined variable customer.first_name at line {small} of order_shipped_v{small}.hbs, recipient {user}, locale de_DE, fell back to the plain text body after {ms}ms"),
    ("scheduler", INFO, "job nightly-reindex-{small} run {hex} finished: processed {num} rows in {small} batches, skipped {small}, wall {ms}ms, peak heap {num} KiB, next run at 02:{small}:00Z on worker {ip}"),
    ("scheduler", DEBUG, "lease renewed for job cleanup-sessions-{small}: holder worker-{small} at {ip}, fencing token {num}, renewed {ms}ms before it ran out, {num} expired sessions removed so far, run {hex}"),
    ("scheduler", ERROR, "job export-orders-{small} run {hex} aborted: statement timeout after {ms}ms while reading batch {small} from replica db-{small}.internal, {num} rows were exported, owner {user}, will retry in 300s"),
    ("profile", INFO, "profile of {user} updated from {ip}: fields=[address, phone] revision={num}, outbox event {hex} written, replicas caught up in {ms}ms, avatar unchanged, marketing consent kept as it was"),
    ("profile", DEBUG, "GET /internal/profiles/{user} served from replica {small} in {ms}us: etag=\"{hex}\" revision={num} fields=28 compressed=gzip caller=checkout-{small} ip={ip} cache-control=private,max-age=30"),
    ("profile", WARN, "replica {small} lags the primary by {ms}ms, above the 500ms objective: last applied LSN {hex}, {num} pending records, reads for {user} are routed to the primary at {ip} for the next {small}s"),
];

/// One log line.
pub struct Line {
    pub service: &'static str,
    pub host: u64,
    pub severity: (u8, &'static str),
    pub body: String,
}

/// Line `i` of the stream of lines: a pure function of `i`.
pub fn line(i: u64) -> Line {
    let pick = mix(SEED, &[i]);
    let (service, severity, template) = TEMPLATES[(pick % TEMPLATES.len() as u64) as usize];
    let mut body = String::with_capacity(256);
    let mut rest = template;
    let mut field = 0u64;
    while let Some((text, tail)) = rest.split_once('{') {
        body.push_str(text);
        let Some((name, tail)) = tail.split_once('}') else {
            break;
        };
        push_value(&mut body, name, mix(SEED, &[i, field]));
        field += 1;
        rest = tail;
    }
    body.push_str(rest);
    Line {
        service,
        host: (pick >> 32) % HOSTS,
        severity,
        body,
    }
}

/// Appends the value the draw `v` gives the field `name`.
fn push_value(body: &mut String, name: &str, v: u64) {
    let value = match name {
        "ip" => format!("10.{}.{}.{}", v % 8, (v >> 8) % 256, (v >> 16) % 256),
        "user" => format!("user{:05}", v % 20_000),
        "hex" => format!("{v:016x}"),
        "num" => format!("{}", v % 1_000_000),
        "ms" => format!("{}", 1 + v % 30_000),
        _ => format!("{}", v % 60),
    };
    body.push_str(&value);
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn the_lines_have_the_shape_the_fixture_states() {
        let lines: Vec<Line> = (0..30_000).map(line).collect();
        let bytes: usize = lines.iter().map(|l| l.body.len()).sum();
        let mean = bytes as f64 / lines.len() as f64;
        assert!((170.0..=230.0).contains(&mean), "{mean} bytes a line");
        let services: HashSet<_> = lines.iter().map(|l| l.service).collect();
        let severities: HashSet<_> = lines.iter().map(|l| l.severity).collect();
        assert_eq!((services.len(), severities.len()), (10, 4));
        assert!(lines.iter().all(|l| !l.body.contains(['{', '}'])));
        // Six of the thirty templates hold the word, and no value can.
        let with_word = lines.iter().filter(|l| l.body.contains(WORD)).count() as f64;
        let share = with_word / lines.len() as f64;
        assert!((0.18..=0.22).contains(&share), "{share} hold the word");
    }
}
