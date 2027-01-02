# The image of the store fault drill (issue #6032, ADR-5567): store_fault_proxy
# and the recorder, for the containers `proxy` and `recorder` of
# store-fault-drill-pod.yaml.tmpl.
#
# Build it from the repository root with BuildKit, which reads
# Dockerfile.dockerignore beside this file in place of the one at the root:
#
#   docker build -f scripts/drill/Dockerfile \
#       --build-arg PYTHON_IMAGE=<a Python 3.12 image>@sha256:<its digest> .
#
# PYTHON_IMAGE has no default, so a build without it fails. It has to have a
# glibc no older than that of the builder below (Debian bookworm), tar, gzip and
# the CA certificates: python:3.12-slim-bookworm is such an image.
ARG PYTHON_IMAGE

# The image and digest of the root Dockerfile's builder.
FROM mirror.gcr.io/library/rust:1.100.0-bookworm@sha256:ade39a710ef85f3506cffcfec3e8a24ba090badef1dff2fb798f71d878833fea AS builder

WORKDIR /app
COPY . .
# Two jobs, for the reason that the root Dockerfile gives.
ENV CARGO_BUILD_JOBS=2
RUN cargo build --release --locked -p ravel-bench --bin store_fault_proxy

FROM ${PYTHON_IMAGE}

ARG PYTHON_IMAGE
COPY --from=builder /app/target/release/store_fault_proxy /usr/local/bin/store_fault_proxy
COPY scripts/drill/store-fault-drill-record.py /usr/local/bin/store-fault-drill-record.py
# The image is given by digest and is Python 3.12, what the pod runs in it is
# there, and the two programs start.
RUN set -eu; \
    case "${PYTHON_IMAGE}" in *@sha256:*) ;; *) echo "PYTHON_IMAGE needs a digest" >&2; exit 1 ;; esac; \
    python3 -c 'import sys; sys.exit(sys.version_info[:2] != (3, 12))'; \
    command -v tar; command -v gzip; test -s /etc/ssl/certs/ca-certificates.crt; \
    store_fault_proxy --help > /dev/null; \
    python3 /usr/local/bin/store-fault-drill-record.py --help > /dev/null
