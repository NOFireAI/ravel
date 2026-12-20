#!/usr/bin/env bash
# Workspace version-drift guard (ADR-0086 decision 8).
#
# Failure class this prevents: a version bump that updates
# `[workspace.package] version` in the root Cargo.toml but leaves one or more
# path dependencies pinned to the old version. Epic #218 shipped a 0.9.3 bump
# that left seven per-crate path dependencies requiring 0.9.2. That compiles,
# because a caret requirement on 0.9.2 is satisfied by a 0.9.3 path crate, so
# the drift stays invisible until a MINOR bump makes those requirements fail to
# resolve, landing the failure on whoever cuts 0.10.0, far from the change that
# caused it.
#
# This asserts the invariant directly: every `version = "..."` attached to a
# path dependency, in every workspace manifest, must equal the root
# `[workspace.package] version`. It reads Cargo.toml text only; no cargo build,
# no toolchain.
#
# It also reads every tracked Cargo.lock: a path package there named like a
# workspace crate must carry the workspace version too.
#
# Exit 0 when every path-dependency and lockfile version matches, 1 on drift
# (each mismatch named as file:line), 2 when the workspace version cannot be
# read at all.
#
# Portability: must run on bash 3.2 (macOS system bash) as well as bash 5, so
# no `mapfile` and no associative arrays (issue #193). The line-by-line parsing
# is done in awk for the same reason.
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
root_manifest=$repo_root/Cargo.toml

fail_setup() {
  echo "check-workspace-versions: $1" >&2
  exit 2
}

[[ -r $root_manifest ]] || fail_setup "cannot read $root_manifest"

# The authoritative version: the `version` key inside the [workspace.package]
# table, not [workspace.dependencies] or any other section. awk tracks the
# current table header so a `version` line elsewhere can never be mistaken for
# it.
ws_version=$(awk '
  /^\[/ { in_pkg = ($0 == "[workspace.package]"); next }
  in_pkg && match($0, /^[[:space:]]*version[[:space:]]*=[[:space:]]*"[^"]*"/) {
    v = substr($0, RSTART, RLENGTH)
    match(v, /"[^"]*"/)
    print substr(v, RSTART + 1, RLENGTH - 2)
    exit
  }
' "$root_manifest")
[[ -n $ws_version ]] ||
  fail_setup "no [workspace.package] version in $root_manifest"

# Every tracked Cargo.toml in the workspace. `git ls-files` keeps vendored,
# target/, and node_modules manifests out of scope without a prune list.
manifests=$(git -C "$repo_root" ls-files '*Cargo.toml' 'Cargo.toml')
[[ -n $manifests ]] || fail_setup "no Cargo.toml files tracked in $repo_root"

# Scan one manifest, printing "<file>:<line>: ..." for each path dependency
# whose version differs from the workspace version. Handles both dependency
# spellings this repo could use:
#   - inline table:  foo = { path = "../foo", version = "0.9.3" }
#   - table header:  [dependencies.foo] / [dev-dependencies.foo] with `path`
#     and `version` on separate lines.
# A path KEY is matched only when preceded by `{`, `,`, or line start, so a
# crate whose NAME ends in "path" (fastpath = { version = "1" }) is not a false
# positive, and a `[[bin]]` `path = "src/..."` target carries no version so it
# is never checked. Exit status: 1 if any drift was printed, else 0.
scan_manifest() {
  awk -v ws="$ws_version" -v file="$1" '
    function verval(s,   v) {
      # Return the quoted value of the first `version = "..."` on the line.
      # Both TOML string forms are accepted: basic (double-quoted) and literal
      # (single-quoted). Cargo writes double quotes, but a hand-edited manifest
      # using literal strings is legal TOML and must not slip past the guard.
      if (match(s, /version[[:space:]]*=[[:space:]]*"[^"]*"/)) {
        v = substr(s, RSTART, RLENGTH)
        match(v, /"[^"]*"/)
        return substr(v, RSTART + 1, RLENGTH - 2)
      }
      if (match(s, /version[[:space:]]*=[[:space:]]*'"'"'[^'"'"']*'"'"'/)) {
        v = substr(s, RSTART, RLENGTH)
        match(v, /'"'"'[^'"'"']*'"'"'/)
        return substr(v, RSTART + 1, RLENGTH - 2)
      }
      return ""
    }

    function bare(v) {
      # Strip a leading comparator so an explicitly caret- or tilde-pinned
      # path dependency is compared on its version, not on its operator:
      # `version = "^0.9.3"` against workspace 0.9.3 is a match, not drift.
      # A comparator on a DIFFERENT version (`"^0.9.2"`) still fails, which is
      # the case that matters.
      sub(/^[[:space:]]*(\^|~|>=|<=|=|>|<)[[:space:]]*/, "", v)
      return v
    }
    function report(ver) {
      printf "%s:%d: path dependency version \"%s\" != workspace version \"%s\"\n", \
        file, FNR, ver, ws
      bad = 1
    }
    # Flush a pending multiline dependency table before moving on.
    function flush(   v) {
      if (tbl_is_dep && tbl_path && tbl_ver != "") {
        if (bare(tbl_ver) != ws) {
          printf "%s:%d: path dependency version \"%s\" != workspace version \"%s\"\n", \
            file, tbl_ver_line, tbl_ver, ws
          bad = 1
        }
      }
      tbl_is_dep = 0; tbl_path = 0; tbl_ver = ""; tbl_ver_line = 0
    }
    # A commented-out line is not a dependency. Without this a stale dep left
    # behind a `#` fails the build, which teaches people to delete the comment
    # rather than fix the version.
    /^[[:space:]]*#/ { next }
    /^\[/ {
      flush()
      # A single-dependency table: [dependencies.NAME], [dev-dependencies.NAME],
      # [build-dependencies.NAME], or a target-scoped variant of any of them.
      tbl_is_dep = ($0 ~ /^\[([^]]*\.)?(dependencies|dev-dependencies|build-dependencies)\.[^]]+\][[:space:]]*$/)
      next
    }
    # Inline-table path dependency: a `path` key inside `{ ... }` on this line,
    # plus a `version` key on the same line.
    /[{,[:space:]]path[[:space:]]*=/ && /version[[:space:]]*=/ {
      ver = verval($0)
      if (ver != "" && bare(ver) != ws) report(ver)
      next
    }
    # Multiline dependency-table body: accumulate path/version until the table
    # ends (next header or EOF), then compare in flush().
    tbl_is_dep && /^[[:space:]]*path[[:space:]]*=/ { tbl_path = 1; next }
    tbl_is_dep && /^[[:space:]]*version[[:space:]]*=/ {
      tbl_ver = verval($0); tbl_ver_line = FNR; next
    }
    END { flush(); exit bad }
  ' "$1"
}

drift=0
while IFS= read -r manifest; do
  [[ -n $manifest ]] || continue
  scan_manifest "$repo_root/$manifest" || drift=1
done <<EOF
$manifests
EOF

# Workspace crate names: every tracked manifest whose [package] table takes
# `version.workspace = true`. A tracked Cargo.lock outside the workspace (a
# fuzz crate, an Antithesis driver) records those crates as path packages at
# the version they had when it was last resolved, so a release that bumps the
# workspace without refreshing it leaves that lockfile behind.
workspace_crates=$(
  while IFS= read -r manifest; do
    [[ -n $manifest ]] || continue
    awk '
      /^\[/ { in_pkg = ($0 == "[package]"); next }
      in_pkg && /^[[:space:]]*name[[:space:]]*=/ {
        n = $0; sub(/^[^"]*"/, "", n); sub(/".*$/, "", n); name = n
      }
      in_pkg && /^[[:space:]]*version\.workspace[[:space:]]*=[[:space:]]*true/ { ws = 1 }
      END { if (ws && name != "") print name }
    ' "$repo_root/$manifest"
  done <<EOF
$manifests
EOF
)
[[ -n $workspace_crates ]] ||
  fail_setup "no manifest in $repo_root takes version.workspace = true"
# One line: BSD awk refuses a newline in a -v value.
workspace_crates=${workspace_crates//$'\n'/ }

lockfiles=$(git -C "$repo_root" ls-files '*Cargo.lock' 'Cargo.lock')

# Scan one lockfile, printing "<file>:<line>: ..." for each path package (a
# [[package]] with no `source`) named like a workspace crate whose version
# differs from the workspace version. Exit status: 1 if any drift was printed.
scan_lockfile() {
  awk -v ws="$ws_version" -v file="$1" -v crates="$workspace_crates" '
    BEGIN {
      n = split(crates, list, " ")
      for (i = 1; i <= n; i++) if (list[i] != "") member[list[i]] = 1
    }
    function flush() {
      if (name != "" && !has_source && (name in member) && ver != ws) {
        printf "%s:%d: lockfile path package %s version \"%s\" != workspace version \"%s\"\n", \
          file, ver_line, name, ver, ws
        bad = 1
      }
      name = ""; ver = ""; ver_line = 0; has_source = 0
    }
    /^\[\[package\]\]/ { flush(); in_pkg = 1; next }
    /^\[/ { flush(); in_pkg = 0; next }
    in_pkg && /^name = "/ { name = $0; sub(/^name = "/, "", name); sub(/".*$/, "", name); next }
    in_pkg && /^version = "/ {
      ver = $0; sub(/^version = "/, "", ver); sub(/".*$/, "", ver); ver_line = FNR; next
    }
    in_pkg && /^source = / { has_source = 1; next }
    END { flush(); exit bad }
  ' "$1"
}

lock_drift=0
while IFS= read -r lockfile; do
  [[ -n $lockfile ]] || continue
  scan_lockfile "$repo_root/$lockfile" || lock_drift=1
done <<EOF
$lockfiles
EOF

if ((drift)); then
  echo "check-workspace-versions: path dependency versions drifted from [workspace.package] version \"$ws_version\"; update the versions listed above (ADR-0086 decision 8)" >&2
fi
if ((lock_drift)); then
  echo "check-workspace-versions: a tracked Cargo.lock records a workspace crate at a version other than [workspace.package] version \"$ws_version\"; refresh each lockfile listed above (cargo update -p <crate> in its directory)" >&2
fi
if ((drift || lock_drift)); then
  exit 1
fi

echo "check-workspace-versions: all path dependency and lockfile versions match [workspace.package] version \"$ws_version\""
