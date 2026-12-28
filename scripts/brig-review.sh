#!/bin/sh
# scripts/brig-review.sh: guest-side entry point for the Ravel Brig
# `review` target (Brigfile, args: [scripts/brig-review.sh]). Runs inside the
# sandbox. See "The review target" in docs/internal/dev-in-brig.md.
#
# It fetches the review prompt, checks out the commit under review in a fresh
# directory, and runs Claude Code headless on that prompt.
#
#   brig-review --commit <sha> --base-ref <ref> --prompt-url <url> \
#     --git-remote-url <url> --model-base-url <url> -- <claude args...>
#
# The options come in any order and set these variables:
#   --commit          FLEET_COMMIT_SHA      the commit under review
#   --base-ref        FLEET_BASE_REF        the branch it is reviewed against
#   --prompt-url      FLEET_PROMPT_URL      where the prompt is fetched from
#   --git-remote-url  FLEET_GIT_REMOTE_URL  the git remote that holds the commit
#   --model-base-url  ANTHROPIC_BASE_URL    the model endpoint
# An option wins over its variable in the environment, and the variable is
# used when the option is missing. Everything after -- goes to claude
# unchanged. When the first argument is neither one of these options nor --,
# every argument goes to claude and every value comes from the environment.
#
# The two tokens come from the environment only, and are never printed or
# written to a file:
#   FLEET_SESSION_TOKEN   bearer token for the prompt service and the git remote
#   ANTHROPIC_AUTH_TOKEN  the model token
#
# Brig replaces every environment value of 4 bytes or more with [masked] in the
# output of the command. That is right for a token, but with a base ref of main
# in the environment it cuts every "main" out of the review. Brig does not mask
# arguments, so the plain values travel as arguments.
#
# All seven values are required. set -x is never turned on: a trace would
# print the token.
set -eu

case "${1:-}" in
  --commit | --base-ref | --prompt-url | --git-remote-url | --model-base-url | --)
    total=$#
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --)
          shift
          break
          ;;
        --commit) name=FLEET_COMMIT_SHA ;;
        --base-ref) name=FLEET_BASE_REF ;;
        --prompt-url) name=FLEET_PROMPT_URL ;;
        --git-remote-url) name=FLEET_GIT_REMOTE_URL ;;
        --model-base-url) name=ANTHROPIC_BASE_URL ;;
        *)
          # Named by position: the text could be a misplaced value.
          echo "brig-review: argument $((total - $# + 1)) is not a known option" >&2
          exit 2
          ;;
      esac
      # No valid value starts with --, so one that does is the next option.
      case "${2-"--"}" in
        --*)
          echo "brig-review: $1 has no value" >&2
          exit 2
          ;;
      esac
      export "$name=$2"
      shift 2
    done
    unset total
    ;;
esac

for name in FLEET_SESSION_TOKEN FLEET_PROMPT_URL FLEET_GIT_REMOTE_URL \
  FLEET_COMMIT_SHA FLEET_BASE_REF ANTHROPIC_BASE_URL ANTHROPIC_AUTH_TOKEN; do
  eval "value=\${$name:-}"
  if [ -z "$value" ]; then
    echo "brig-review: $name is not set" >&2
    exit 1
  fi
done
unset value name

# Brig's generic boot does not pass the image's ENV on to the guest, so the
# toolchain paths are set here, as in brig-dev.sh.
export RUSTUP_HOME="${RUSTUP_HOME:-/usr/local/rustup}"
export CARGO_HOME="${CARGO_HOME:-/usr/local/cargo}"
export PATH="$CARGO_HOME/bin:$PATH"
export npm_config_cache="${npm_config_cache:-/opt/npm-cache}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"

# The token reaches git only through this helper, which reads it from the
# environment of the git process. It is not in a URL, a config file or argv.
# The helper is bound to the remote's own scheme and host, so git offers the
# token to no other host.
git_origin="${FLEET_GIT_REMOTE_URL%%://*}://"
git_rest="${FLEET_GIT_REMOTE_URL#*://}"
git_origin="$git_origin${git_rest%%/*}"
export FLEET_SESSION_TOKEN
export GIT_TERMINAL_PROMPT=0
export GIT_CONFIG_COUNT=3
export GIT_CONFIG_KEY_0="credential.$git_origin.helper"
export GIT_CONFIG_VALUE_0=
export GIT_CONFIG_KEY_1="credential.$git_origin.helper"
# shellcheck disable=SC2016 # the helper expands the variable itself
export GIT_CONFIG_VALUE_1='!f() { echo username=x-access-token; echo "password=$FLEET_SESSION_TOKEN"; }; f'
# A detached git maintenance would keep the token in its environment.
export GIT_CONFIG_KEY_2=maintenance.auto
export GIT_CONFIG_VALUE_2=false

umask 077
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
prompt="$tmp/prompt.md"
work="$tmp/work"
# Build output stays out of the checkout and is removed with it.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$tmp/target}"

# curl reads its config, which holds the header, from stdin, so the token is
# not in argv. printf is a shell builtin.
printf 'header = "Authorization: Bearer %s"\n' "$FLEET_SESSION_TOKEN" |
  curl -fsS -K - -o "$prompt" "$FLEET_PROMPT_URL"
chmod 600 "$prompt"

mkdir "$work"
cd "$work"
git init -q .
git remote add origin "$FLEET_GIT_REMOTE_URL"

depth=200
round=1
merge_base=
base_spec="+refs/heads/$FLEET_BASE_REF:refs/remotes/origin/$FLEET_BASE_REF"
while :; do
  # Each side is fetched on its own at an absolute depth. A later, larger
  # --depth deepens a ref that is already present. --deepen does not on
  # every git: 2.56 left the base at its first depth.
  git fetch -q "--depth=$depth" origin "$FLEET_COMMIT_SHA"
  git fetch -q "--depth=$depth" origin "$base_spec"
  if merge_base=$(git merge-base "origin/$FLEET_BASE_REF" "$FLEET_COMMIT_SHA" 2>/dev/null) &&
    [ -n "$merge_base" ]; then
    break
  fi
  if [ "$round" -ge 5 ]; then
    echo "brig-review: no merge base between origin/$FLEET_BASE_REF and $FLEET_COMMIT_SHA within depth $depth" >&2
    echo "brig-review: fetched $(git rev-list --count "origin/$FLEET_BASE_REF" 2>/dev/null || echo 0) commits of the base and $(git rev-list --count "$FLEET_COMMIT_SHA" 2>/dev/null || echo 0) of the commit; git $(git version | cut -d' ' -f3)" >&2
    exit 1
  fi
  round=$((round + 1))
  depth=$((depth * 2))
done

# The fetches are done. The agent reads untrusted text and runs commands, so
# it gets neither the session token nor the git helper. unset alone is not
# enough: a child can read its parent's original environment from
# /proc/<pid>/environ. So this shell is replaced, with exec, by a new one
# that never held them. The agent still holds ANTHROPIC_AUTH_TOKEN, which it
# needs to call the model.
#
# The new shell also does everything that touches the commit's files. The
# commit is untrusted: its rust-toolchain.toml can point rustc and cargo at
# programs of its own, and a checkout runs the filters git is configured
# with. So the work tree stays empty while the token is around.
unset FLEET_SESSION_TOKEN FLEET_PROMPT_URL
unset GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0 GIT_CONFIG_KEY_1 GIT_CONFIG_VALUE_1 \
  GIT_CONFIG_KEY_2 GIT_CONFIG_VALUE_2

# shellcheck disable=SC2016 # the new shell expands these itself
exec sh -c '
  set -e
  trap "cd / && rm -rf \"\$0\"" EXIT
  # The prompt is read before the files of the commit are on disk. A program
  # of the commit runs as this user and could rewrite the file, and the agent
  # would then start on instructions the commit wrote.
  prompt=$(cat "$0/prompt.md")
  git checkout -q --detach "$FLEET_COMMIT_SHA"

  # A commit can pin a toolchain the image lacks, and this sandbox cannot
  # download one. The review still runs, from the diff and the files.
  for tool in rustc cargo; do
    "$tool" --version ||
      echo "brig-review: $tool does not run here, so the review cannot build or test" >&2
  done
  git --version
  echo "merge base: $1"
  shift

  rc=0
  printf "%s\n" "$prompt" |
    claude -p --output-format stream-json --verbose --dangerously-skip-permissions \
      "$@" || rc=$?
  exit "$rc"
' "$tmp" "$merge_base" "$@"
