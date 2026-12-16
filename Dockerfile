# Multi-stage build for the ravel-server container image (ADR-0034, decision 5).
#
# One multi-mode server image: ravel-server runs `--mode all|gateway|query|
# maintain`, selected at runtime by the operator via the CRD-driven Deployment
# spec, so no mode is baked in here. ravel-cli ships in the same image for
# one-shot maintain and inspection use.
#
# This Dockerfile has three final runtime targets: `server` (ravel-server plus
# ravel-cli), `operator` (the Kubernetes operator), and `ingest-router` (the
# ingest fan-out router). Stages are named so `--target server`,
# `--target operator`, or `--target ingest-router` builds only that one image.

# ---- Builder ----------------------------------------------------------------
# Pinned to the workspace toolchain (rust-toolchain.toml channel = 1.100.0) so
# the image build uses the same compiler CI and local development pin to.
# Pulled through mirror.gcr.io, Google's cache of Docker Hub, at the same
# digest: CI runners share IP addresses that Docker Hub throttles and refuses.
FROM mirror.gcr.io/library/rust:1.100.0-bookworm@sha256:ade39a710ef85f3506cffcfec3e8a24ba090badef1dff2fb798f71d878833fea AS builder

WORKDIR /app

# All proto compilation in this workspace uses protox (pure Rust); no protoc,
# no network, and no extra apt packages are needed in the builder.
#
# The whole workspace is copied in one layer rather than doing a manifest-only
# dependency pre-build. That optimization only speeds up incremental rebuilds,
# and it is fragile here: every internal crate is a path dependency, so a
# manifest-only cache layer is invalidated by any crate source change anyway.
# For a from-scratch image build (the CI and release case) it buys nothing, so
# it is left out deliberately to keep the file simple and correct. .dockerignore
# keeps the build context small.
COPY . .

# ravel-server with every opt-in surface the workspace ships: `sql` (POST
# /api/v1/sql), `flight-sql` (Flight SQL on the gRPC listener), and `otap`
# (OpenTelemetry Arrow metrics ingest, registered only when the process is
# started with `--otap`). The README
# support matrix names this feature set, and the CI lanes that assemble images
# from prebuilt binaries (ci.yml k8s-build, k8s-nightly.yml, through
# scripts/build-prebuilt-binaries.sh in this builder image) build the same
# one. ravel-cli has no feature flags and is
# built plain. --locked builds against the committed Cargo.lock.
#
# CARGO_BUILD_JOBS is capped, not left at cargo's default (one job per host
# core): the root Cargo.toml's release profile (lto = "thin", codegen-units =
# 1, debug = 1) gives each rustc a high peak RSS, and datafusion's crates are
# the worst of them. Measured on an 8 GiB / 8-core Docker host: the default
# (8 parallel jobs) reliably OOM-kills the build partway through
# datafusion-functions-aggregate (docker stats showed 7+ GiB used just before
# the kill); capping to 2 jobs, everything else identical, builds clean. 2 is
# deliberately conservative rather than tuned to one specific host's RAM,
# since this Dockerfile has to build on whatever the CI runner and every
# developer's machine actually provide, not just the box this was measured on.
ENV CARGO_BUILD_JOBS=2
RUN cargo build --release --locked -p ravel-server --features sql,flight-sql,otap,agents,mcp \
    && cargo build --release --locked -p ravel-cli \
    && cargo build --release --locked -p ravel-operator \
    && cargo build --release --locked -p ravel-ingest-router

# Split debug info out of each binary (ADR-0086 decision 3). The four cargo
# invocations above stay four and stay separate: this workspace is
# resolver = "3", so collapsing them into one -p ... -p ... --features
# ravel-server/sql,ravel-server/flight-sql,ravel-server/otap,ravel-server/agents,ravel-server/mcp
# would unify the DataFusion and arrow feature trees into the other three
# binaries and silently change what ships. [profile.release] debug = 1 also
# stays (ADR-0036 depends on it for line-level profiling); rather than dropping
# symbols to shrink the artifact, we separate them here and strip the shipped
# copy. Order matters: extract the .debug copy FIRST, then strip and link, or
# --add-gnu-debuglink would point at contents already discarded.
# --add-gnu-debuglink is required, not decoration: it lets gdb resolve symbols
# from a downloaded .debug file by name, with no manual symbol-file step.
RUN set -eux; \
    cd target/release; \
    for bin in ravel-server ravel-cli ravel-operator ravel-ingest-router; do \
        objcopy --only-keep-debug "$bin" "$bin.debug"; \
        objcopy --strip-debug --add-gnu-debuglink="$bin.debug" "$bin"; \
    done

# ---- Runtime: server image --------------------------------------------------
# distroless/cc: glibc (no untested musl), ships ca-certificates for
# object_store's TLS path against real AWS S3, and carries no shell or package
# manager. The :nonroot tag runs as an unprivileged user by default.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS server

COPY --from=builder /app/target/release/ravel-server /usr/local/bin/ravel-server
COPY --from=builder /app/target/release/ravel-cli /usr/local/bin/ravel-cli

# Documentation only: HTTP (OTLP/HTTP, health) and gRPC (OTLP/gRPC) ports.
EXPOSE 4318 4317

# No default CMD: the operator supplies every argument (--mode, --store, listen
# addresses, tenant tokens, ...) from the CRD, so baking defaults in would only
# create a second source of truth. Every ravel-server flag defaults to
# something runnable (--mode all, --store memory, --listen-http
# 127.0.0.1:4318), so a bare `docker run <image>` does NOT print usage and
# exit -- it starts a real server against an in-memory store and blocks.
# `docker run <image> --help` is the runtime smoke test; a bare `docker run`
# is a real (if minimally configured) server process, not a no-op.
ENTRYPOINT ["/usr/local/bin/ravel-server"]

# ---- Runtime: operator image ------------------------------------------------
# The Kubernetes operator (ADR-0034 decision 5): same distroless/cc:nonroot
# base and the same CARGO_BUILD_JOBS=2 builder stage as the server image, so it
# inherits the OOM fix without a second build configuration.
# `--target operator` builds only this image.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS operator

COPY --from=builder /app/target/release/ravel-operator /usr/local/bin/ravel-operator

# No ports: the operator makes outbound calls to the Kubernetes API server and
# serves nothing itself.

# The operator takes its configuration from the ambient Kubernetes environment
# (in-cluster service account or kubeconfig). `--print-crd` emits the
# CustomResourceDefinition and exits, which is how deploy/k8s/operator/crd.yaml
# is regenerated.
ENTRYPOINT ["/usr/local/bin/ravel-operator"]

# ---- Runtime: ingest-router image -------------------------------------------
# The ingest fan-out router (ADR-0080): same distroless/cc:nonroot base and the
# same CARGO_BUILD_JOBS=2 builder stage as the server and operator images, so it
# inherits the OOM fix without a second build configuration.
# `--target ingest-router` builds only this image.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS ingest-router

COPY --from=builder /app/target/release/ravel-ingest-router /usr/local/bin/ravel-ingest-router

# The router watches EndpointSlices via the ambient Kubernetes environment
# (in-cluster service account or kubeconfig) and reverse-proxies ingest traffic
# to gateway pods; every listen address and flag is supplied by the operator
# from the CRD, so no default CMD is baked in.
ENTRYPOINT ["/usr/local/bin/ravel-ingest-router"]

# ---- Debug symbols (non-runtime) --------------------------------------------
# ADR-0086 decision 3. A scratch stage carrying ONLY the four separated .debug
# files produced by the objcopy step in the builder, nothing runnable. The
# publish workflow exports this stage with `--output type=local` and uploads
# the result as workflow artifacts; task #248's release job attaches them next
# to the stripped binaries so downloaded symbols resolve by name. This is never
# a runtime target and no image is published from it.
FROM scratch AS debug-symbols

COPY --from=builder /app/target/release/ravel-server.debug /
COPY --from=builder /app/target/release/ravel-cli.debug /
COPY --from=builder /app/target/release/ravel-operator.debug /
COPY --from=builder /app/target/release/ravel-ingest-router.debug /
