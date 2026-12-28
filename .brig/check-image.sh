#!/usr/bin/env bash
# Checks a built ravel-dev guest image (.brig/Dockerfile) against this
# checkout. The brig-image workflow runs it before a pull request passes and
# before main publishes.
#
#   .brig/check-image.sh <image>
#
# Run from the repository root. It fails when the image's Rust toolchain is
# not the one rust-toolchain.toml names, a component or gate tool is missing,
# Node's major version is not sdk/typescript/.node-version, the image's
# registry cannot serve Cargo.lock offline, or /usr/local/bin/brig-review is
# not scripts/brig-review.sh.
set -euo pipefail

image=${1:?usage: .brig/check-image.sh <image>}
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

channel=$(sed -n 's/^channel *= *"\(.*\)"/\1/p' rust-toolchain.toml)
node_major=$(tr -d ' \r\n' < sdk/typescript/.node-version)
node_major=${node_major#v}
node_major=${node_major%%.*}
[ -n "$channel" ] || { echo "check-image: no channel in rust-toolchain.toml" >&2; exit 1; }
[ -n "$node_major" ] || { echo "check-image: sdk/typescript/.node-version is empty" >&2; exit 1; }

# Brig mounts the guest home over /root, so the checks run with an empty one
# to prove nothing the image needs lives there. pipefail makes a check's
# status the first failing command's, not its last pipe stage's.
run() {
  docker run --rm --entrypoint bash --tmpfs /root -e HOME=/root "$image" -c "set -o pipefail; $1"
}

fail=0
check() {
  local name=$1 script=$2 out
  if out=$(run "$script" 2>&1); then
    echo "ok    $name: $out"
  else
    echo "FAIL  $name: $out" >&2
    fail=1
  fi
}

check rustc "rustc --version | grep -F 'rustc $channel ' "
check default-toolchain "rustup default | grep -F '$channel-'"
check one-toolchain "test \$(rustup toolchain list | wc -l) -eq 1 && rustup toolchain list | grep -F '$channel-'"
check components "rustup component list --installed | grep -E '^(rustfmt|clippy|llvm-tools)' | sort | tr '\n' ' ' | grep -E 'clippy.*llvm-tools.*rustfmt'"
check nextest "cargo nextest --version | grep -E '^cargo-nextest '"
check cargo-deny "cargo deny --version"
check node "node --version | grep -E '^v$node_major\\.'"
check npm-cache "test -d \"\$npm_config_cache/_cacache\" && echo \$npm_config_cache"
for tool in git gh jq python3 curl claude cc; do
  check "$tool" "command -v $tool"
done

# The review entry script is the repository's, and only root owns it, with no
# write bit.
if docker run --rm --entrypoint cat "$image" /usr/local/bin/brig-review | cmp - scripts/brig-review.sh &&
  [ "$(docker run --rm --entrypoint stat "$image" -c '%U %a' /usr/local/bin/brig-review)" = "root 555" ]; then
  echo "ok    brig-review: matches scripts/brig-review.sh, root 555"
else
  echo "FAIL  brig-review: differs from scripts/brig-review.sh or is not root 555" >&2
  fail=1
fi

# The registry serves Cargo.lock with no network: the checkout is mounted
# read-only and cargo fetch runs offline against the image's registry.
if out=$(docker run --rm --entrypoint bash --network none --tmpfs /root -e HOME=/root \
  -v "$root:/src:ro" -w /src "$image" -c 'cargo fetch --locked --offline' 2>&1); then
  echo "ok    registry: cargo fetch --locked --offline"
else
  echo "FAIL  registry: $out" >&2
  fail=1
fi

exit "$fail"
