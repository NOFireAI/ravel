//! Issue #5365: `spec.gateway.defaultIngestMode` reaches the gateway
//! Deployment the operator applies, as `--default-ingest-mode <value>`, and
//! no other Deployment; unset, no Deployment carries the flag.
//!
//! Issue #5485: `spec.gateway.requiredIngestMode` does the same as
//! `--required-ingest-mode <value>`, and the `IngestModeChosen` condition is
//! in the status the operator sends, on a pass that succeeds and on one that
//! fails.
//!
//! One reconcile pass runs from a `RavelCluster` object against a loopback
//! fake apiserver that records every Deployment apply and the status, so the assertions are
//! on what the operator sent, not on a render function called directly.

#![allow(clippy::expect_used)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use kube::{Client, Config};
use ravel_operator::controller;
use ravel_operator::crd::RavelClusterSpec;
use ravel_operator::health;
use ravel_operator::reconcile::qualify_job_input_hash;
use serde_json::{Value, json};
use tokio::net::TcpListener;

const NAMESPACE: &str = "default";
const INSTANCE: &str = "rc";
const CREDENTIALS_RV: &str = "cred-1";
/// Base64 of 64 `0` characters: a well-formed audit-token key and maintain
/// key, so no tier is held back for a missing one.
const KEY_B64: &str =
    "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMA==";
const DEPLOYMENTS: &str = "/apis/apps/v1/namespaces/default/deployments/";

fn spec(gateway: &Value) -> Value {
    let mut spec = json!({
        "image": "ravel-server:test",
        "shards": 1,
        "storage": { "s3": {
            "bucket": "ravel",
            "region": "us-east-2",
            "credentialsSecretRef": { "name": "ravel-s3" },
        }},
        "auditTokenKeySecretRef": { "name": "audit-key" },
        "maintain": { "enabled": true, "keySecretRef": { "name": "maintain-keys" } },
    });
    spec["gateway"] = gateway.clone();
    spec
}

/// The `RavelCluster` with `gateway` as its `spec.gateway` and `conditions`
/// as the conditions an earlier pass left in its status.
fn cluster(gateway: &Value, conditions: &Value) -> Value {
    let spec = spec(gateway);
    let typed: RavelClusterSpec = serde_json::from_value(spec.clone()).expect("spec parses");
    json!({
        "apiVersion": "ravel.nofire.ai/v1alpha1",
        "kind": "RavelCluster",
        "metadata": {
            "name": INSTANCE,
            "namespace": NAMESPACE,
            "uid": "00000000-0000-0000-0000-000000005365",
            "resourceVersion": "1",
            "generation": 1,
        },
        "spec": spec,
        // Already qualified for these inputs, so the pass goes past the
        // qualification gate to the Deployments.
        "status": {
            "storeQualifiedHash": qualify_job_input_hash(&typed, Some(CREDENTIALS_RV)),
            "conditions": conditions,
        },
    })
}

fn secret(name: &str, data: Value) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": { "name": name, "namespace": NAMESPACE, "resourceVersion": CREDENTIALS_RV },
        "data": data,
    })
}

fn empty_list(kind: &str, api_version: &str) -> Value {
    json!({
        "apiVersion": api_version,
        "kind": kind,
        "metadata": { "resourceVersion": "1" },
        "items": [],
    })
}

fn failure(reason: &str, code: StatusCode) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Status",
        "metadata": {},
        "status": "Failure",
        "reason": reason,
        "code": code.as_u16(),
    })
}

/// The cluster served, whether Deployment applies are refused, every
/// Deployment apply by Deployment name, and the last status patch that
/// carries conditions.
struct Fake {
    cluster: Value,
    refuse_deployments: bool,
    applies: Mutex<BTreeMap<String, Value>>,
    status: Mutex<Option<Value>>,
}

fn json_response(status: StatusCode, body: &Value) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
    *response.status_mut() = status;
    response.headers_mut().insert(
        "content-type",
        hyper::header::HeaderValue::from_static("application/json"),
    );
    response
}

async fn apiserver(
    fake: Arc<Fake>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let is_watch = req
        .uri()
        .query()
        .is_some_and(|query| query.split('&').any(|pair| pair == "watch=true"));
    let body = req
        .into_body()
        .collect()
        .await
        .map(|collected| collected.to_bytes())
        .unwrap_or_default();
    if method == Method::GET && is_watch {
        std::future::pending::<()>().await;
    }

    let secrets = format!("/api/v1/namespaces/{NAMESPACE}/secrets/");
    let status = format!(
        "/apis/ravel.nofire.ai/v1alpha1/namespaces/{NAMESPACE}/ravelclusters/{INSTANCE}/status"
    );
    let applied = || serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null);

    let response = match (&method, path.as_str()) {
        (&Method::GET, "/apis/ravel.nofire.ai/v1alpha1/ravelclusters") => json_response(
            StatusCode::OK,
            &json!({
                "apiVersion": "ravel.nofire.ai/v1alpha1",
                "kind": "RavelClusterList",
                "metadata": { "resourceVersion": "1" },
                "items": [fake.cluster.clone()],
            }),
        ),
        (&Method::GET, "/apis/apps/v1/deployments") => {
            json_response(StatusCode::OK, &empty_list("DeploymentList", "apps/v1"))
        }
        (&Method::GET, "/api/v1/services") => {
            json_response(StatusCode::OK, &empty_list("ServiceList", "v1"))
        }
        (&Method::GET, "/apis/networking.k8s.io/v1/ingresses") => json_response(
            StatusCode::OK,
            &empty_list("IngressList", "networking.k8s.io/v1"),
        ),
        (&Method::GET, p) if p == format!("{secrets}ravel-s3") => json_response(
            StatusCode::OK,
            &secret(
                "ravel-s3",
                json!({ "accessKeyId": "YQ==", "secretAccessKey": "Yg==" }),
            ),
        ),
        (&Method::GET, p) if p == format!("{secrets}audit-key") => json_response(
            StatusCode::OK,
            &secret("audit-key", json!({ "key": KEY_B64 })),
        ),
        (&Method::GET, p) if p == format!("{secrets}maintain-keys") => json_response(
            StatusCode::OK,
            &secret("maintain-keys", json!({ "keys": KEY_B64 })),
        ),
        (&Method::PATCH, p) if p == status => {
            let patch = applied();
            if patch["status"]["conditions"].is_array() {
                *fake.status.lock().expect("lock") = Some(patch["status"].clone());
            }
            json_response(StatusCode::OK, &fake.cluster)
        }
        (&Method::PATCH, p) if p.starts_with(DEPLOYMENTS) => {
            let name = p.trim_start_matches(DEPLOYMENTS).to_string();
            fake.applies.lock().expect("lock").insert(name, applied());
            if fake.refuse_deployments {
                let code = StatusCode::FORBIDDEN;
                return Ok(json_response(code, &failure("Forbidden", code)));
            }
            let mut deployment = applied();
            deployment["status"] = json!({ "replicas": 1, "readyReplicas": 1 });
            json_response(StatusCode::OK, &deployment)
        }
        // Every other server-side apply echoes the applied object back.
        (&Method::PATCH, _) => json_response(StatusCode::OK, &applied()),
        // Nothing else exists: every other read and every delete is a 404.
        _ => json_response(
            StatusCode::NOT_FOUND,
            &failure("NotFound", StatusCode::NOT_FOUND),
        ),
    };
    Ok(response)
}

async fn serve_fake(listener: TcpListener, fake: Arc<Fake>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let fake = Arc::clone(&fake);
        tokio::spawn(async move {
            let service = service_fn(move |req| apiserver(Arc::clone(&fake), req));
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

/// What one reconcile pass sent: the container args of every Deployment it
/// applied, by Deployment name, and the `status` it wrote.
struct Pass {
    args: BTreeMap<String, Vec<String>>,
    status: Value,
}

/// Run the operator against a fake serving `cluster` until its first status
/// write that carries conditions, then stop it.
async fn reconcile_once(cluster: Value, refuse_deployments: bool) -> Pass {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let fake = Arc::new(Fake {
        cluster,
        refuse_deployments,
        applies: Mutex::default(),
        status: Mutex::default(),
    });
    let fake_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fake apiserver binds");
    let fake_addr = fake_listener.local_addr().expect("fake apiserver address");
    tokio::spawn(serve_fake(fake_listener, Arc::clone(&fake)));

    let client = Client::try_from(Config::new(
        format!("http://{fake_addr}")
            .parse()
            .expect("fake apiserver URI"),
    ))
    .expect("client builds");
    let health_listener = health::bind("127.0.0.1:0".parse().expect("valid address"))
        .await
        .expect("health listener binds");
    let operator = tokio::spawn(controller::run_on(health_listener, client, None, None));

    for _ in 0..200 {
        if fake.status.lock().expect("lock").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    operator.abort();
    let status = fake
        .status
        .lock()
        .expect("lock")
        .clone()
        .expect("the pass wrote a status");
    let applies = fake.applies.lock().expect("lock").clone();
    let args = applies
        .into_iter()
        .map(|(name, deployment)| {
            let args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
                .as_array()
                .expect("container args")
                .iter()
                .map(|a| a.as_str().expect("string arg").to_string())
                .collect();
            (name, args)
        })
        .collect();
    Pass { args, status }
}

async fn applied_args(gateway: Value) -> BTreeMap<String, Vec<String>> {
    reconcile_once(cluster(&gateway, &json!([])), false)
        .await
        .args
}

fn flag_values<'a>(args: &'a [String], flag: &str) -> Vec<&'a str> {
    args.iter()
        .enumerate()
        .filter(|(_, a)| a.as_str() == flag)
        .map(|(i, _)| args.get(i + 1).map_or("", String::as_str))
        .collect()
}

/// Every Deployment the pass applied: the three `ravel-server` tiers.
fn assert_tiers(applied: &BTreeMap<String, Vec<String>>) {
    assert_eq!(
        applied.keys().map(String::as_str).collect::<Vec<_>>(),
        ["rc-gateway", "rc-maintain", "rc-query"],
        "the pass applies every tier"
    );
}

#[tokio::test]
async fn reconcile_passes_each_mode_to_the_gateway_deployment_only() {
    for mode in ["strict", "buffered"] {
        let applied = applied_args(json!({ "defaultIngestMode": mode })).await;
        assert_tiers(&applied);
        for (name, args) in &applied {
            let want: &[&str] = if name == "rc-gateway" { &[mode] } else { &[] };
            assert_eq!(
                flag_values(args, "--default-ingest-mode"),
                want,
                "{mode}: {name}: {args:?}"
            );
            assert!(
                !args
                    .iter()
                    .any(|a| a.contains("default-ingest-mode") && a != "--default-ingest-mode"),
                "{name}: no other spelling of the flag: {args:?}"
            );
        }
    }
}

#[tokio::test]
async fn reconcile_with_the_field_unset_renders_the_flag_nowhere() {
    let applied = applied_args(json!({})).await;
    assert_tiers(&applied);
    for (name, args) in &applied {
        assert!(
            !args.iter().any(|a| a.contains("default-ingest-mode")),
            "{name}: {args:?}"
        );
    }
}

/// The status's one condition of this type.
fn condition<'a>(status: &'a Value, kind: &str) -> &'a Value {
    let found: Vec<&Value> = status["conditions"]
        .as_array()
        .expect("conditions")
        .iter()
        .filter(|c| c["type"] == kind)
        .collect();
    assert_eq!(found.len(), 1, "exactly one {kind}: {status}");
    found[0]
}

fn message(condition: &Value) -> &str {
    condition["message"].as_str().expect("message")
}

/// Issue #5485: over unset, `none` and `strict`, the gateway Deployment the
/// operator applies carries `--required-ingest-mode` 0 or 1 times with that
/// value and no other Deployment does, and the status it sends carries
/// `IngestModeChosen` to match, beside an `Available=True` it does not touch.
#[tokio::test]
async fn reconcile_sends_the_required_mode_flag_and_the_chosen_condition() {
    for (gateway, value, chosen, reason, needle) in [
        (
            json!({}),
            None,
            "False",
            "BufferedByDefault",
            "acknowledged from memory",
        ),
        (
            json!({ "requiredIngestMode": "none" }),
            Some("none"),
            "True",
            "SetInSpec",
            "none requires nothing",
        ),
        (
            json!({ "requiredIngestMode": "strict" }),
            Some("strict"),
            "True",
            "SetInSpec",
            "strict is required",
        ),
    ] {
        let pass = reconcile_once(cluster(&gateway, &json!([])), false).await;
        assert_tiers(&pass.args);
        for (name, args) in &pass.args {
            let want: Vec<&str> = value.filter(|_| name == "rc-gateway").into_iter().collect();
            assert_eq!(
                flag_values(args, "--required-ingest-mode"),
                want,
                "{name}: {args:?}"
            );
            assert_eq!(
                args.iter()
                    .filter(|a| a.contains("required-ingest-mode"))
                    .count(),
                want.len(),
                "{name}: no other spelling of the flag: {args:?}"
            );
        }
        let cond = condition(&pass.status, "IngestModeChosen");
        assert_eq!(cond["status"], chosen, "{gateway}: {cond}");
        assert_eq!(cond["reason"], reason, "{gateway}: {cond}");
        assert_eq!(cond["observedGeneration"], 1, "{gateway}: {cond}");
        assert!(message(cond).contains(needle), "{gateway}: {cond}");
        assert_eq!(condition(&pass.status, "Available")["status"], "True");
    }
}

/// Issue #5485: a pass that fails, here because every Deployment apply is
/// refused, still sends `IngestModeChosen`, `False` and `True` alike.
/// `Degraded=True` and `Available=False` keep the failure's own reason.
///
/// FLIP: dropping the condition from either status writer's input fails this
/// test or `reconcile_sends_the_required_mode_flag_and_the_chosen_condition`.
#[tokio::test]
async fn a_failed_reconcile_sends_the_chosen_condition_beside_degraded() {
    for (gateway, chosen, reason) in [
        (json!({}), "False", "BufferedByDefault"),
        (
            json!({ "requiredIngestMode": "strict" }),
            "True",
            "SetInSpec",
        ),
    ] {
        let pass = reconcile_once(cluster(&gateway, &json!([])), true).await;
        let cond = condition(&pass.status, "IngestModeChosen");
        assert_eq!(cond["status"], chosen, "{gateway}: {cond}");
        assert_eq!(cond["reason"], reason, "{gateway}: {cond}");
        let degraded = condition(&pass.status, "Degraded");
        assert_eq!(degraded["status"], "True", "{degraded}");
        assert_eq!(degraded["reason"], "ReconcileError", "{degraded}");
        let available = condition(&pass.status, "Available");
        assert_eq!(available["status"], "False", "{available}");
        assert_eq!(available["reason"], "ReconcileError", "{available}");
    }
}

/// Issue #5485: a second pass with nothing changed sends the stored
/// `lastTransitionTime` back, and setting a field moves the condition to
/// `True` with a new one.
#[tokio::test]
async fn chosen_condition_keeps_its_transition_time_until_a_field_is_set() {
    const STORED: &str = "2000-01-01T00:00:00Z";
    let first = reconcile_once(cluster(&json!({}), &json!([])), false).await;
    let mut stored = first.status["conditions"].clone();
    for c in stored.as_array_mut().expect("conditions") {
        c["lastTransitionTime"] = json!(STORED);
    }

    let unchanged = reconcile_once(cluster(&json!({}), &stored), false).await;
    let cond = condition(&unchanged.status, "IngestModeChosen");
    assert_eq!(cond["status"], "False");
    assert_eq!(cond["lastTransitionTime"], STORED);

    let gateway = json!({ "requiredIngestMode": "none" });
    let set = reconcile_once(cluster(&gateway, &stored), false).await;
    let cond = condition(&set.status, "IngestModeChosen");
    assert_eq!(cond["status"], "True");
    assert!(cond["lastTransitionTime"].is_string(), "{cond}");
    assert_ne!(cond["lastTransitionTime"], STORED);
}
