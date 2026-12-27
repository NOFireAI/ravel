#!/bin/sh
# Runs a program under the moved clock of the retention upgrade drill
# (ADR-5558 decision 6), or refuses to start it.
#
# usage: drill-faketime-run.sh PROGRAM [ARGS]
#
# The checks are those of antithesis/catalog-maintenance/ravel/faketime-run.sh,
# which is tied to that stack's /faketime volume and to x86-64. libfaketime
# fails open: with a missing library or offset file, or a static program, the
# program runs on the real clock and says nothing.
#
# Environment:
#   LD_PRELOAD               the libfaketime library, and nothing else
#   FAKETIME_TIMESTAMP_FILE  the file that holds the offset, such as +900
#
# Exit 70: the program would have missed the jump and was not started.
# Otherwise the program's own exit code.
fail() {
    echo "faketime: $*" >&2
    exit 70
}
[ $# -ge 1 ] || fail "no program named"
[ -n "${LD_PRELOAD:-}" ] && [ -r "$LD_PRELOAD" ] || fail "LD_PRELOAD '${LD_PRELOAD:-}' is not a readable library"
[ -n "${FAKETIME_TIMESTAMP_FILE:-}" ] && [ -r "$FAKETIME_TIMESTAMP_FILE" ] \
    || fail "FAKETIME_TIMESTAMP_FILE '${FAKETIME_TIMESTAMP_FILE:-}' is not readable"
# FAKETIME overrides the file for this one probe.
base=$(FAKETIME=+0 date +%s) || fail "date failed"
ahead=$(FAKETIME=+1d date +%s) || fail "date failed"
moved=$((ahead - base))
[ "$moved" -ge 86000 ] && [ "$moved" -le 86800 ] \
    || fail "a one-day offset moved date by ${moved} s: libfaketime is not interposing"
case "$(uname -m)" in
    x86_64) loader=ld-linux-x86-64.so.2 ;;
    aarch64 | arm64) loader=ld-linux-aarch64.so.1 ;;
    *) fail "no glibc loader name known for $(uname -m)" ;;
esac
program=$(command -v "$1") || fail "no program $1"
head -c 4096 "$program" | grep -qa "$loader" \
    || fail "$program does not load through $loader, so LD_PRELOAD cannot reach its clock reads"
exec "$@"
