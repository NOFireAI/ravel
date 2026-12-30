# Recorded Tempo exchanges

`grafana-13.4.1-tempo-3.0.0.jsonl` holds request and response pairs
recorded on 2026-12-30 between Grafana's Tempo data source and a real
Tempo, through `proxy.py`. ADR-5697 fixes its route table against this
file, and the `/tempo` route tests replay it.

| What | Version | Image digest |
|---|---|---|
| Grafana | 13.4.1 (Tempo plugin 13.5.1) | `grafana/grafana@sha256:5733544633c2af3000acf7cb689848aaa9a87f8562d15e3f27b3f0f1341263a7` |
| Tempo | v3.0.0 | `grafana/tempo@sha256:1ce31d6d7ffab62189685e8c47881d4a561c5d38bd0dbd66e40ca83cef07923d` |

## Format

One JSON object per line:

- `client`: `grafana` when Grafana sent the request, `direct` when it was
  sent with curl to record a route Grafana did not call.
- `method`, `path` (with the query string as sent), `request_headers`
  (`Accept` only).
- `status`, `response_content_type`, and `response_body` for text or
  `response_body_base64` for protobuf.

Repeats of one request shape were dropped. `start` and `end` values are
the recording's own clock.

`ingested-otlp.json` is the one trace Tempo held: two spans in two
services, one with an error status.

## What Grafana sent

- Save and test: `GET /api/echo`.
- Trace by id: `GET /api/v2/traces/<id>?start=&end=` with
  `Accept: application/protobuf`. An unknown id is a 200 with an empty
  message, and Grafana reports it as not found in the time range.
- Search: `GET /api/search?q=<TraceQL>&limit=20&start=&end=` over plain
  HTTP with `Accept: application/json`. Streaming was off, the default.
- Tag names: `GET /api/v2/search/tags?limit=5000`.
- Tag values: `GET /api/v2/search/tag/<scoped tag>/values?limit=5000&tag=<scoped tag>`,
  with `q=<TraceQL of the other filters>` once any filter is set.

- TraceQL tab with a bare trace id as the query:
  `GET /api/search?q=<32 hex>&start=&end=`, with no `limit`. Tempo answers
  400 with a parse error. The recording made this request by posting a
  `traceql` query to Grafana's query API; the Explore page itself routes
  a bare id to the trace route above.

Grafana did not call `/api/traces/<id>`, `/api/status/buildinfo` or the v1
tag routes. Their pairs are `direct`.

## Recording again

1. Start Tempo with `tempo.yaml` and publish ports 3200 and 4318.
2. Run `python3 proxy.py http://localhost:3200 record.jsonl 3299`.
3. Start Grafana with anonymous admin access and
   `grafana-datasource.yaml` provisioned.
4. Post `ingested-otlp.json` to `http://localhost:4318/v1/traces` with
   current timestamps.
5. In Grafana: test the data source, open the trace by id, and run the
   Explore search builder empty, with every field set, and with two
   values in one field.
6. Send the `direct` requests with curl through port 3299.
7. Run `python3 build_fixture.py record.jsonl` and save its output as the
   fixture. It marks each pair's `client`, keeps only the `Accept` header
   and drops repeats.
