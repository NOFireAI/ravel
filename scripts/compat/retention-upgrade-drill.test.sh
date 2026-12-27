#!/usr/bin/env bash
# Case suite of the retention upgrade drill
# (scripts/compat/retention-upgrade-drill.sh, retention_drill.py,
# drill-faketime-run.sh): the verdict phase on canned runs, the step order, the
# client against a fake server on loopback. No store, no container, no ravel
# binary, no libfaketime.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
# shellcheck source=scripts/compat/drill-lib.sh
. "$HERE/drill-lib.sh"
DRILL="$HERE/retention-upgrade-drill.sh"
JUDGE="$HERE/retention_drill.py"
SHIPPED_RULES="$ROOT/deploy/prometheus/ravel.rules.yaml"

TMP=$(mktemp -d)
FAKE_PID=""
cleanup() {
  if [ -n "$FAKE_PID" ]; then kill -KILL -- "-$FAKE_PID" 2> /dev/null || true; fi
  rm -rf "${TMP:?}"
}
trap cleanup EXIT

pass=0
fail=0
ok() {
  pass=$((pass + 1))
  echo "ok   $1"
}
bad() {
  fail=$((fail + 1))
  echo "FAIL $1"
}
has() {
  if grep -qF -- "$2" "$1"; then ok "$3"; else bad "$3: no '$2' in: $(cat "$1")"; fi
}

bash "$DRILL" plan --leg walk > "$TMP/walk.steps"
bash "$DRILL" plan --leg corrected > "$TMP/corrected.steps"
bash "$DRILL" plan --leg walk-fold > "$TMP/walk-fold.steps"

# Canned records of a passing run, changed by EDIT, python run with:
#   keys    {listing name: set of keys}
#   scrapes {name: [server time, {site: count}]}
#   logs    {server name: [line]}
#   clock   [[step, process, offset, moved]]
#   probe   what the store answered to the old role's LIST
#   heads   {HEAD reading: {snapshot part: [data key]}, or None for no HEAD,
#           or the lines themselves} (walk-fold)
#   P, H    the hashes of the plain and the held tenant
cat > "$TMP/canned.py" << 'EOP'
import os, sys
leg, out, steps_file, edit = sys.argv[1:5]
P, H = "ab" * 16, "cd" * 16
steps = [s.split() for s in open(steps_file).read().splitlines()]
T0 = 1_800_000_000


def key(t, rest):
    return "t/%s/l/%s" % (t, rest)


U = "11111111-2222-4333-8444-55555555555%d.1.00000000000000000001"
X1, X2 = (key(P, "c/0001/20270115T08/%s.cmt" % (U % n)) for n in (1, 2))
XD1, XD2 = (key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % n)) for n in (1, 2))
XR, XP = key(P, "c/0001/20270115T08/l1.0123456789abcdef.cmt"), key(P, "l1/0001/20270115T08/a.0000.b.rseg")
Y, YD = key(P, "c/0001/20270115T10/%s.cmt" % (U % 3)), key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % 3))
K, KD = key(P, "c/0001/20270116T23/%s.cmt" % (U % 4)), key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % 4))
HC, HD = key(H, "c/0001/20270115T08/%s.cmt" % (U % 5)), key(H, "l0/0001/%s.0123456789abcdef.rseg" % (U % 5))
HOLD = "t/%s/u/c/0000/20270115T08/x.cmt" % H
TOMBS = {key(P, "c/0001/20270115T08/retire.tmb"), key(P, "c/0001/20270115T10/retire.tmb")}
MARKS = {key(P, "maint/unn/0001/20270115T08/retire.unn"), key(P, "maint/unn/0001/20270115T10/retire.unn")}
HT, HM = key(H, "c/0001/20270115T08/retire.tmb"), key(H, "maint/unn/0001/20270115T08/retire.unn")
HELD = {HC, HD, HOLD}
OLDS = {XR, XP, Y, YD}

keys = {"written": {X1, X2, XD1, XD2} | HELD, "expiring": OLDS | HELD, "phase-old": OLDS | {K, KD} | HELD}
keys["expiry"] = keys["phase-old"] | TOMBS | {HT}
keys["horizon"] = keys["expiry"] | MARKS | {HM}
AFTER = {K, KD, HT, HM} | HELD
heads = {}
# walk-fold: hour 08 is the first bucket, hour 10 the later one.
T1, T2 = sorted(TOMBS)
M1, M2 = sorted(MARKS)
FIRST, LATER = {XR, XP}, {Y, YD}


def part(t, n):
    return "t/%s/catalog/l/snap/%d.%016x.csnap" % (t, 500000 + n, n)


if leg == "walk-fold":
    HEADS = {"t/%s/catalog/l/HEAD" % t for t in (P, H)}
    live = OLDS | {K, KD} | HELD | HEADS
    keys["phase-old"] = live | {part(P, 1), part(P, 2), part(H, 2)}
    keys["expiry"] = live | {T1, HT} | {part(P, 2), part(P, 3)}
    keys["horizon"] = live | TOMBS | {M1, HT, HM} | {part(P, 3), part(P, 4)}
    keys["phase-old-retention"] = set(keys["horizon"])
    keys["phase-upgrade-refused"] = keys["horizon"] - FIRST
    keys["blocked"] = set(keys["phase-upgrade-refused"])
    keys["cleared"] = (keys["blocked"] | {M2, part(P, 5)}) - {part(P, 3), part(P, 4)}
    keys["phase-head-blocked"] = AFTER | HEADS | TOMBS | MARKS | {part(P, 5), part(P, 6)}
    keys["phase-access-returns"] = AFTER | HEADS | {part(P, 5), part(P, 6)}
    heads = {
        "superseded.plain": {part(P, 1): [XP, YD]},
        "old.plain": {part(P, 2): [XP, YD]},
        "old.held": {part(H, 2): [HD]},
        "expiry.plain": {part(P, 3): [XP, YD, KD]},
        "upgrade.plain": {part(P, 4): [YD, KD]},
        "blocked.plain": {part(P, 4): [YD, KD]},
        "cleared.plain": {part(P, 5): [KD]},
        "end.plain": {part(P, 6): [KD]},
    }
elif leg == "walk":
    keys["phase-old-retention"] = set(keys["horizon"])
    keys["phase-upgrade-refused"] = AFTER | TOMBS | MARKS
    keys["phase-access-returns"] = set(AFTER)
else:
    keys["phase-corrected"] = set(AFTER)

clock, offset, last, jumps = [], 0, 0, {}
for s in steps:
    if s[0] == "jump":
        offset += int(s[2])
        last = T0 + offset
        jumps[s[1]] = last
    elif s[0] == "proof":
        for process in ["store"] + s[2:]:
            clock.append([s[1], process, offset, offset])


def line(level, msg, tenant, shard, rest):
    return "2027-01-19T00:00:00Z %s ravel_server::maintain: maintenance: %s tenant=%s signal=Logs shard=%d %s" % (
        level, msg, tenant, shard, rest)


def done(tenant, shard, retired, blocked=0):
    return line("INFO", "retention + compaction pass complete", tenant, shard,
                "retired=%d compacted=0 blocked_by_pinned_window=%d unnamed_markers_written=0" % (retired, blocked))


def denied(tenant, shard):
    return line("WARN", "retention/compaction pass failed; retried next tick", tenant, shard, "error=access denied: List")


def swept(tenant, shard):
    return line("INFO", "sweep pass complete", tenant, shard, "deleted=0")


def sweep_failed(tenant, shard):
    return line("WARN", "sweep pass failed; retried next tick", tenant, shard, "error=access denied: List")


def folded(tenant, no_op="false", signal="Logs"):
    return ("2027-01-19T00:00:00Z INFO ravel_server::fold: catalog fold complete tenant=%s signal=%s no_op=%s "
            "rebuilt=false watermark_hour=Some(500002)" % (tenant, signal, no_op))


def fold_failed(tenant):
    return ("2027-01-19T00:00:00Z WARN ravel_server::fold: catalog fold failed; the index degrades to listing until "
            "a later fold succeeds tenant=%s signal=Logs error=access denied: Put" % tenant)


SWEPT = [swept(t, s) for t in (P, H) for s in (0, 1, 2)]


probe = "denied"
if leg == "walk-fold":
    logs = {
        "old-window": [denied(P, 1), denied(H, 1), done(P, 0, 0)],
        "refused": [done(P, 0, 0), done(P, 1, 2), done(P, 2, 0), done(H, 1, 1)],
        "blocked": [done(P, 0, 0), done(P, 1, 2), done(P, 2, 0), done(H, 1, 1), folded(P), folded(H),
                    folded(P, signal="Metrics"), done(P, 0, 0), done(P, 1, 2, 1), done(P, 2, 0), folded(P, "true")],
        "blocked-window": [folded(P), folded(H), done(P, 0, 0), done(P, 1, 2), done(P, 2, 0), done(H, 1, 1)],
        "returns": [done(P, 1, 2), done(H, 1, 1)] + SWEPT,
    }
    scrapes = {
        "refused.before": [jumps["window"] + 40, {"retention": 0, "sweep": 0, "gc": 0}],
        "refused.after": [jumps["window"] + 62, {"retention": 2, "sweep": 6, "gc": 0}],
        "returns.after": [last + 90, {"retention": 0, "sweep": 0, "gc": 0}],
    }
elif leg == "walk":
    logs = {
        "old-window": [denied(P, 1), denied(H, 1), done(P, 0, 0)],
        "refused": [done(P, 0, 0), done(P, 1, 2), done(P, 2, 0), done(H, 1, 1)],
        "returns": [done(P, 1, 2), done(H, 1, 1)] + SWEPT,
    }
    scrapes = {
        "refused.before": [last + 40, {"retention": 0, "sweep": 0, "gc": 0}],
        "refused.after": [last + 62, {"retention": 2, "sweep": 6, "gc": 0}],
        "returns.after": [last + 90, {"retention": 0, "sweep": 0, "gc": 0}],
    }
else:
    logs = {n: [done(P, 1, 2), done(H, 1, 1)] + SWEPT for n in ("expiry", "horizon", "window")}
    scrapes = {n + ".after": [last, {"retention": 0, "sweep": 0, "gc": 0}] for n in logs}
stamps = ["stamp old_server pinned sha256=x", "stamp old_cli pinned sha256=y"]
policy = ["verdict call-1 pass", "verdict call-2 pass"]

exec(edit)


def save(name, lines):
    with open(os.path.join(out, name), "w") as f:
        f.writelines(s + "\n" for s in lines)


os.mkdir(out + "/policy")
save("policy/verdict", policy)
save("stamps", stamps)
save("steps", [" ".join(s) for s in steps])
save("plain.hash", [P])
save("held.hash", [H])
save("last-jump", [str(j) for j in jumps.values()])
save("clock", [" ".join(map(str, c)) for c in clock])
save("list-probe", [probe])
for name, listing in keys.items():
    save("keys." + name, [k + "\t2027-01-15T08:00:00.000Z\t10" for k in sorted(listing)])
for name, parts in heads.items():
    if parts is None:
        save("head." + name, ["HEAD at t/x/catalog/l/HEAD is absent or unreadable: not found"])
        continue
    if isinstance(parts, list):
        save("head." + name, parts)
        continue
    lines = ["store: s3", "format_version: 1", "signal: logs (2)", "watermark_hour: 500002", "parts: %d" % len(parts)]
    for i, (name_, named) in enumerate(parts.items()):
        lines += [
            "  part[%d] range=0..=500002 key=%s blake3=00 size=10 entry_count=%d" % (i, name_, len(named)),
            "    column_stats (field 7): ABSENT",
            "    entries (decoded): %d" % len(named),
            "    stamps: entries=%d stamped=0" % len(named)]
        lines += ["      entry[%d] level=0 shard=1 ingest_hour_bucket=499990 writer_id=ab writer_epoch=1 writer_seq=1 "
                  "key=%s" % (n, k) for n, k in enumerate(named)]
    save("head." + name, lines)
for name, lines in logs.items():
    save(name + ".log", lines)
for name, (at, counts) in scrapes.items():
    save("scrape." + name, ["# at %d" % at] + [
        'ravel_maintain_count_index_list_refused_total{mode="maintain",signal="%s",site="%s"} %d' % (sig, site, n)
        for sig, sites in (("metrics", dict.fromkeys(counts, 0)), ("logs", counts)) for site, n in sites.items()])
EOP

RULES=$SHIPPED_RULES
# verdict LEG EDIT [STEPS]: the shipped verdict phase on a canned run, its
# output in $TMP/o and its exit code in CODE.
verdict() {
  rm -rf "${TMP:?}/run"
  mkdir -p "$TMP/run/$1"
  python3 "$TMP/canned.py" "$1" "$TMP/run/$1" "${3:-$TMP/$1.steps}" "$2"
  CODE=0
  DRILL_RUN="$TMP/run" DRILL_RULES="$RULES" bash "$DRILL" verdict --leg "$1" > "$TMP/o" 2>&1 || CODE=$?
}

# case_rows LEG "FAILED ROWS" NAME EDIT [STEPS]: exactly the named rows fail,
# and with them the drill.
case_rows() {
  local leg=$1 want=$2 name=$3 got code=1
  verdict "$leg" "$4" "${5:-}"
  got=$(awk '$1 == "verdict" && $3 != "pass" { print $2 }' "$TMP/o" | sort | paste -sd' ')
  [ -n "$want" ] || code=0
  if [ "$got" = "$want" ] && [ "$CODE" -eq "$code" ]; then
    ok "$leg: $name"
  else
    bad "$leg: $name: exit $CODE, failed rows '$got', want '$want': $(tail -n 4 "$TMP/o")"
  fi
}

# --- the verdict -------------------------------------------------------------

case_rows walk "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=walk rows=46" "walk has 46 rows"
case_rows corrected "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=corrected rows=32" "corrected has 32 rows"
case_rows walk-fold "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=walk-fold rows=66" "walk-fold has 66 rows"

# The figures and the function that compares them, from the drill itself.
eval "$(grep -E '^(SHARDS|[A-Z]+_WRITES|TENANTS|[A-Z]+_BUCKETS|ADMIN_CALLS|PHASES_[A-Z]+)=' "$DRILL")"
eval "$(sed -n '/^stated_figures() {/,/^}/p; /^figure_rows() {/,/^}/p' "$DRILL")"
# every_figure NAME AWK: with every figure of the report changed by AWK, every
# figure row fails.
every_figure() {
  local n failed
  for LEG in walk corrected walk-fold; do
    # shellcheck disable=SC2034  # read by stated_figures
    case "$LEG" in
      walk) PHASES=$PHASES_WALK ;;
      corrected) PHASES=$PHASES_CORRECTED ;;
      walk-fold) PHASES=$PHASES_FOLD ;;
    esac
    stated_figures | awk '{ print "figure " $0 }' | awk "$2" > "$TMP/report"
    n=$(stated_figures | wc -l)
    failed=$(figure_rows "$TMP/report" | grep -c ' FAIL ' || true)
    if [ "$failed" -eq "$n" ] && [ "$n" -gt 0 ]; then ok "$LEG: $1"; else bad "$LEG: $1: $failed of $n rows failed"; fi
  done
}
every_figure "every figure one too high fails" '{ $3 += 1; print }'
every_figure "every figure one too low fails" '{ $3 -= 1; print }'
every_figure "every figure present twice fails" '{ print; print }'
every_figure "every figure absent fails" '$2 == ""'

rows_case() {
  if drill_iam_rows_exact "$TMP/v" one two > /dev/null; then bad "$1"; else ok "$1"; fi
}
printf 'verdict one pass x\n' > "$TMP/v"
rows_case "a verdict with a missing row fails"
printf 'verdict one pass x\nverdict two pass x\nverdict two pass x\n' > "$TMP/v"
rows_case "a verdict with a repeated row fails"
case_rows walk "clock-seal" "a clock row with a reading missing" "clock = [c for c in clock if c[:2] != ['seal', 'gateway']]"
case_rows walk "tombstones-written" "a listing that was not taken" "del keys['expiry']"
case_rows walk "old-release" "binaries that were not checked" "stamps = stamps[1:]"
case_rows walk "policy-preflight" "a failed policy call" "policy.append('verdict call-3 FAIL')"

# --- the fixture -------------------------------------------------------------

case_rows walk "fixture-commit-records fixture-data-objects" \
  "superseded inputs still there at expiry" \
  "[keys[n].update({X1, XD1}) for n in ('expiring', 'phase-old', 'phase-old-retention', 'phase-upgrade-refused')]"
case_rows walk "deleted-compaction-records deleted-parts fixture-compaction-records fixture-parts" \
  "a first hour that was never compacted" "[v.difference_update({XR, XP}) for v in keys.values()]"
case_rows corrected "kept-deleted" "a log that had not expired is gone" "keys['phase-corrected'] -= {K}"

# --- old-retention -----------------------------------------------------------

case_rows walk "old-deleted" "old-retention: v0.39.0 deleted one object" "keys['phase-old-retention'] -= {Y}"
case_rows walk "old-denied-units" "old-retention: no denial reported" "logs['old-window'] = [done(P, 1, 2), done(H, 1, 1)]"
case_rows walk "old-denied-units" "old-retention: another error is not a denial" \
  "logs['old-window'][0] = logs['old-window'][0].replace('access denied', 'timeout')"
case_rows walk "old-list-denied" "old-retention: the store allowed the LIST" "probe = 'empty'"
case_rows walk "markers-written" "old-retention: a marker was not written" "keys['horizon'] -= {HM}"

# --- upgrade-refused ---------------------------------------------------------

case_rows walk "deleted-commit-records deleted-compaction-records deleted-data-objects deleted-parts" \
  "upgrade-refused: refusal counted, SweptPartial, tombstone kept, nothing deleted" "keys['phase-upgrade-refused'] |= OLDS"
case_rows walk "deleted-parts" "upgrade-refused: the L1 part stayed" "keys['phase-upgrade-refused'] |= {XP}"
case_rows walk "refusals-retention refusals-sweep" "upgrade-refused: right sum, wrong split between the sites" \
  "scrapes['refused.after'][1].update(retention=6, sweep=2)"
case_rows walk "refusals-sweep" "upgrade-refused: the sweep refused one shard more" "scrapes['refused.after'][1].update(sweep=7)"
case_rows walk "refused-swept-partial" "upgrade-refused: a bucket was blocked, not swept in part" "logs['refused'][1] = done(P, 1, 2, 1)"
case_rows walk "refused-swept-partial refused-tombstones" "upgrade-refused: a tombstone went in spite of the refusal" \
  "keys['phase-upgrade-refused'] -= {sorted(TOMBS)[0]}"
case_rows walk "refused-markers" "upgrade-refused: a marker went in spite of the refusal" \
  "keys['phase-upgrade-refused'] -= {sorted(MARKS)[0]}"
case_rows walk "new-failed-passes" "upgrade-refused: the pass failed as v0.39.0's does" "logs['refused'].append(denied(P, 2))"
case_rows walk "new-failed-passes" "access-returns: a sweep failed" "logs['returns'].append(sweep_failed(P, 2))"
case_rows walk "new-sweeps-complete" "access-returns: one shard's sweep never finished" "logs['returns'].remove(swept(P, 2))"
case_rows corrected "new-failed-passes" "corrected: a sweep failed in the first of three passes" "logs['expiry'].append(sweep_failed(H, 0))"
case_rows corrected "new-sweeps-complete" "corrected: one shard's sweep never finished" "logs['window'].remove(swept(H, 0))"

# --- walk-fold: the catalog HEAD ---------------------------------------------

NO_HEAD="keys['phase-old'] -= HEADS; heads.update({'old.plain': None, 'old.held': None})"
case_rows walk-fold "catalog-parts-left head-exists head-names-expiring head-names-held" "precondition: no HEAD after v0.39.0" "$NO_HEAD"
case_rows walk-fold "head-names-expiring" "precondition: HEAD is there and names no expiring object" "heads['old.plain'] = {part(P, 2): []}"
case_rows walk-fold "head-names-expiring" "precondition: HEAD names one expiring object of two" "heads['old.plain'] = {part(P, 2): [XP]}"
case_rows walk-fold "head-names-held" "precondition: the held tenant's HEAD names nothing" "heads['old.held'] = {part(H, 2): []}"
case_rows walk-fold "head-names-held" "precondition: another tenant's HEAD is not the held tenant's" "heads['old.held'] = heads['old.plain']"
case_rows walk-fold "blocked-head-buckets blocked-markers catalog-parts-left" "a HEAD reading that was not taken" "del heads['blocked.plain']"
case_rows walk-fold "cleared-head-buckets" "a HEAD that is gone does not count as one that names nothing" "heads['cleared.plain'] = None"
case_rows walk-fold "end-head-expired end-head-kept" "a HEAD reading that lacks a part it states" \
  "heads['end.plain'] = ['parts: 2', '  part[0] range=0..=1 key=%s blake3=0' % part(P, 6), '    entries (decoded): 1', '      entry[0] level=0 key=%s' % KD]"
case_rows walk-fold "end-head-expired end-head-kept" "a HEAD reading that lacks an entry it states" \
  "heads['end.plain'] = ['parts: 1', '  part[0] range=0..=1 key=%s blake3=0' % part(P, 6), '    entries (decoded): 2', '      entry[0] level=0 key=%s' % KD]"
case_rows walk-fold "upgrade-head-buckets" "v0.39.0's fold did not drop the first hour" "heads['upgrade.plain'][part(P, 4)].append(XP)"

BLOCKED_END="[keys[n].update(LATER) for n in ('phase-head-blocked', 'phase-access-returns')]
[heads.__setitem__(n, heads['blocked.plain']) for n in ('cleared.plain', 'end.plain')]"
case_rows walk-fold "cleared-head-buckets deleted-commit-records deleted-data-objects end-head-expired last-blocked last-emptied" \
  "blocked: HEAD names the later hour to the end, and it stays" "$BLOCKED_END"
case_rows walk-fold "blocked-by-head blocked-head-buckets catalog-parts-left cleared-folds cleared-head-buckets cleared-markers deleted-commit-records deleted-compaction-records deleted-data-objects deleted-parts end-head-expired end-tombstones last-blocked last-emptied refused-emptied refused-markers upgrade-head-buckets" \
  "blocked: HEAD names everything to the end and nothing was deleted" \
  "[keys[n].update(OLDS | TOMBS | {part(P, 4)}) for n in keys if n.startswith('phase-') and n != 'phase-old' or n in ('blocked', 'cleared')]
[keys[n].difference_update(MARKS) for n in keys if n not in ('horizon',)]
[heads.__setitem__(n, {part(P, 4): [XP, YD, KD]}) for n in ('upgrade.plain', 'blocked.plain', 'cleared.plain', 'end.plain')]
logs['blocked'] = [s for s in logs['blocked'] if 'no_op=false' not in s]"
case_rows walk-fold "blocked-by-head" "blocked: the pass reports one bucket fewer" "logs['blocked'][1] = done(P, 1, 1)"
case_rows walk-fold "blocked-by-head" "blocked: the pass reports one bucket more" "logs['blocked'][1] = done(P, 1, 3)"
case_rows walk-fold "blocked-by-head" "blocked: the pinned-query window held the bucket, not HEAD" "logs['blocked'][1] = done(P, 1, 2, 1)"
case_rows walk-fold "last-blocked" "blocked: one bucket is still blocked in the last pass" "logs['blocked-window'][3] = done(P, 1, 3)"
case_rows walk-fold "blocked-by-head blocked-deleted" "blocked: the pass deleted what HEAD names" "keys['blocked'] -= LATER"
case_rows walk-fold "blocked-markers" "blocked: a marker was written while HEAD names the bucket" "keys['blocked'].add(M2)"
case_rows walk-fold "blocked-head-buckets" "blocked: HEAD had dropped the bucket before the pass" "heads['blocked.plain'] = heads['cleared.plain']"
case_rows walk-fold "blocked-deleted refused-emptied" "upgrade-refused: a bucket kept whole is not one swept in part" "keys['phase-upgrade-refused'] |= FIRST"
case_rows walk-fold "cleared-folds" "cleared: the build under test never folded" "logs['blocked'] = [s for s in logs['blocked'] if 'no_op=false' not in s]"
case_rows walk-fold "cleared-markers" "cleared: no marker after the fold" "keys['cleared'] -= {M2}"
case_rows walk-fold "new-failed-passes" "a fold of the build under test failed" "logs['refused'].append(fold_failed(P))"
case_rows walk-fold "new-failed-passes" "a fold failed under the corrected role" "logs['returns'].append(fold_failed(H))"
case_rows walk-fold "" "a failed fold of v0.39.0 is not the build under test's" "logs['old-window'].append(fold_failed(P))"
case_rows walk-fold "end-head-kept" "HEAD lost a log that had not expired" "heads['end.plain'] = {part(P, 6): []}"
case_rows walk-fold "catalog-parts-left" "a snapshot part that named an expired object is left" "keys['phase-access-returns'].add(part(P, 4))"
case_rows walk-fold "catalog-index-objects" "an index object is left" \
  "keys['phase-access-returns'].add('t/%s/catalog/l/idx/500002.00.cstat' % P)"
case_rows walk-fold "tombstones-written" "the later hour got no tombstone" "keys['horizon'] -= {T2}"
case_rows walk-fold "clock-blocked" "clock: the store did not follow the jump past the later horizon" \
  "[c.__setitem__(3, c[3] - 86400) for c in clock if c[:2] == ['blocked', 'store']]"
case_rows walk-fold "alert refusals-retention refusals-sweep" "alert: no refusal does not fire, two jumps later" \
  "scrapes['refused.after'][1].update(retention=0, sweep=0)"

# The arguments the maintain process is started with, from the drill's own
# maintain_up, with everything it calls stubbed.
eval "$(sed -n '/^fold_flags() {/,/^}/p; /^maintain_up() {/,/^}/p' "$DRILL")"
# maintain_args LEG [INTERVAL]
maintain_args() (
  # shellcheck disable=SC2030,SC2034  # read by maintain_up
  LEG=$1 D=$TMP JUDGE=true PORT=1 RETENTION_H=72 INTERVAL_S=20 MAINTAIN_URL=x
  # shellcheck disable=SC2329  # called by maintain_up
  step() { :; }
  # shellcheck disable=SC2329
  role_env() { :; }
  # shellcheck disable=SC2329
  python3() { :; }
  # shellcheck disable=SC2329
  start_server() { echo " $* "; }
  maintain_up name bin user ${2:+"$2"}
)
# flags_case NAME WANT DENY LEG [INTERVAL]
flags_case() {
  local name=$1 want=$2 deny=$3 got
  shift 3
  got=$(maintain_args "$@")
  if [[ $got == *" --mode maintain "* && $got == *"$want"* && $got != *"$deny"* ]]; then ok "$name"; else bad "$name: $got"; fi
}
flags_case "walk-fold: a maintain process folds" " --fold-interval-secs 10 " "--disable-fold" walk-fold 10
flags_case "walk-fold: one with no interval folds at the default" " --retention-default 72h " "fold" walk-fold
flags_case "walk: a maintain process does not fold" " --disable-fold " "--fold-interval-secs" walk 10
flags_case "corrected: a maintain process does not fold" " --disable-fold " "--fold-interval-secs" corrected 10
if grep -q -- '--disable-fold' "$TMP/walk-fold.steps"; then bad "walk-fold: a step has the fold off"; else ok "walk-fold: no step has the fold off"; fi

# --- access-returns and corrected --------------------------------------------

case_rows walk "returns-refusals-retention" "access-returns: the counter rose again" "scrapes['returns.after'][1].update(retention=1)"
case_rows walk "end-tombstones" "access-returns: a tombstone stayed" "keys['phase-access-returns'].add(sorted(TOMBS)[0])"
case_rows corrected "refusals-sweep" "corrected: one refusal in the first of three passes" "scrapes['expiry.after'][1].update(sweep=1)"
case_rows corrected "end-markers end-tombstones" "corrected: the bucket was not retired" \
  "keys['phase-corrected'] |= {sorted(TOMBS)[0], sorted(MARKS)[0]}"

# --- held --------------------------------------------------------------------

case_rows walk "held-deleted-access-returns" "held: one held object deleted at the end" "keys['phase-access-returns'] -= {HD}"
case_rows walk "held-deleted-upgrade-refused" "held: one held object absent after a middle phase and back at the end" \
  "keys['phase-upgrade-refused'] -= {HC}"
case_rows corrected "held-deleted-corrected" "held: one held object deleted" "keys['phase-corrected'] -= {HC}"

# --- the clock ---------------------------------------------------------------

case_rows walk "clock-window" "clock: the store's time did not move at one jump, the server's did" \
  "[c.__setitem__(3, c[3] - 5130) for c in clock if c[:2] == ['window', 'store']]"
case_rows corrected "clock-expiry" "clock: the server's time did not move, the store's did" \
  "[c.__setitem__(3, c[3] - 129600) for c in clock if c[:2] == ['expiry', 'maintain']]"
case_rows walk "clock-seal" "clock: six seconds off is outside the tolerance" \
  "[c.__setitem__(3, c[3] + 6) for c in clock if c[:2] == ['seal', 'store']]"
case_rows walk "clock-returns" "clock: the store was not read" "clock = [c for c in clock if c[:2] != ['returns', 'store']]"

# --- the alert ---------------------------------------------------------------

# rules SED: a copy of the shipped rule file, changed.
rules() {
  sed -E "$1" "$SHIPPED_RULES" > "$TMP/rules.yaml"
  if cmp -s "$SHIPPED_RULES" "$TMP/rules.yaml"; then bad "the edit '$1' changed nothing"; fi
  RULES="$TMP/rules.yaml"
}
rules '/- alert: RavelMaintainCountIndexListRefused/,/runbook:/d'
case_rows walk "alert alert-scrapes" "alert: the rule is gone from the file" ""
rules '/list_refused_total/s/> 0/> 100/'
case_rows walk "alert" "alert: the threshold is the file's" ""
rules '/list_refused_total/s/refused_total/refused_other_total/'
case_rows walk "alert" "alert: the metric is the file's" ""
rules '/list_refused_total/s/\[30m\]/[10s]/'
case_rows walk "alert alert-scrapes" "alert: the window is the file's, and one scrape alone does not fire" ""
rules '/list_refused_total/s/increase/rate/'
case_rows walk "alert alert-scrapes" "alert: another function is refused" ""
has "$TMP/o" "the expression is not one this drill evaluates" "the refusal prints the expression"
rules '/list_refused_total/s/> 0/> 0 or vector(1)/'
case_rows walk "alert alert-scrapes" "alert: a trailing clause is refused" ""
rules '/list_refused_total/s/sum by/max by/'
case_rows walk "alert alert-scrapes" "alert: another aggregation is refused" ""
RULES=$SHIPPED_RULES
case_rows walk "alert alert-scrapes" "alert: a scrape from before the last jump is not used" "scrapes['refused.before'][0] = last - 1"
case_rows walk "alert refusals-retention refusals-sweep" "alert: no refusal does not fire" \
  "scrapes['refused.after'][1].update(retention=0, sweep=0)"

# --- the step order ----------------------------------------------------------

# mutated PYTHON: the plan of a copy of the drill whose source s PYTHON
# changed, in $TMP/moved.steps.
mutated() {
  rm -rf "${TMP:?}/copy"
  mkdir -p "$TMP/copy/scripts"
  cp -r "$HERE" "$TMP/copy/scripts/compat"
  python3 - "$TMP/copy/scripts/compat/retention-upgrade-drill.sh" "$1" << 'EOP'
import sys
s = before = open(sys.argv[1]).read()
line = '  admin_user new-maintain "$NEW_ROLE"\n'
exec(sys.argv[2])
assert s != before and line in before, "the edit changed nothing"
open(sys.argv[1], "w").write(s)
EOP
  bash "$TMP/copy/scripts/compat/retention-upgrade-drill.sh" plan --leg walk > "$TMP/moved.steps"
}
mutated "s = s.replace(line, '').replace('  qualify\n', '  qualify\n' + line)"
case_rows walk "admin-calls-after-jump" "steps: a user created after the first jump" "" "$TMP/moved.steps"
mutated "s = s.replace(line, '')"
case_rows walk "admin-calls" "steps: a user never created" "" "$TMP/moved.steps"

# Every process that signs a request starts under the offset: the store, a
# server, ravel-cli three times, the S3 helper and the writer.
grep -nE '"\$(OLD_CLI|STORE_BIN|bin)" -|"\$STORE_BIN" "|drill_s3\.py" "|\$JUDGE" write' "$DRILL" > "$TMP/starts"
if [ "$(wc -l < "$TMP/starts")" -eq 7 ] && ! grep -qvF '"${CLOCKED[@]}"' "$TMP/starts"; then
  ok "steps: every process that signs a request starts under the offset"
else
  bad "steps: a start outside the offset, or not 7 of them: $(cat "$TMP/starts")"
fi

# --- the pins and the clock wrapper ------------------------------------------

mkdir "$TMP/old"
for f in ravel-server ravel-cli; do for a in amd64 arm64; do echo x > "$TMP/old/$f-linux-$a"; done; done
CODE=0
DRILL_STORE_BIN=/bin/true DRILL_NEW=/bin/true DRILL_OLD="$TMP/old" DRILL_RUN="$TMP/pinned" \
  bash "$DRILL" preflight --leg walk > "$TMP/o" 2>&1 || CODE=$?
if [ "$CODE" -eq 1 ] && [ ! -e "$TMP/pinned" ]; then ok "another v0.39.0 binary is refused before the run starts"; else bad "pins: exit $CODE"; fi
has "$TMP/o" "sha256 mismatch" "the refusal says why"

echo +0 > "$TMP/offset"
# wrapper NAME WANT ENV...: drill-faketime-run.sh refuses to start `true`.
wrapper() {
  local name=$1 want=$2
  shift 2
  CODE=0
  env "$@" "$HERE/drill-faketime-run.sh" true > "$TMP/o" 2>&1 || CODE=$?
  if [ "$CODE" -eq 70 ] && grep -qF -- "$want" "$TMP/o"; then ok "$name"; else bad "$name: exit $CODE: $(cat "$TMP/o")"; fi
}
LIBM=$(python3 -c 'import ctypes; ctypes.CDLL("libm.so.6"); print(next(s.split()[-1] for s in open("/proc/self/maps") if "libm.so" in s))')
wrapper "clock wrapper: no library preloaded" "is not a readable library" -u LD_PRELOAD FAKETIME_TIMESTAMP_FILE="$TMP/offset"
wrapper "clock wrapper: no offset file" "is not readable" LD_PRELOAD="$LIBM" FAKETIME_TIMESTAMP_FILE="$TMP/none"
wrapper "clock wrapper: a library that moves no clock" "libfaketime is not interposing" LD_PRELOAD="$LIBM" FAKETIME_TIMESTAMP_FILE="$TMP/offset"

# --- the client --------------------------------------------------------------

cat > "$TMP/fake.py" << 'EOP'
import http.server, os, sys

polls = [0]
# (last pass, last fold) by poll of /late/metrics: the pass that runs while the
# fold completes is 7, so the first that started after it is 8.
LATE = [(5, 0), (6, 0), (6, 3), (7, 3), (7, 3), (8, 3)]


class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def answer(self, body=b"", token=None):
        self.send_response(200)
        self.send_header("content-length", str(len(body)))
        if token:
            self.send_header("x-ravel-commit-token", token)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        polls[0] += self.path == "/metrics"
        if self.path == "/late/metrics":
            done, fold = LATE[min(polls[0], len(LATE) - 1)]
            polls[0] += 1
            self.answer(b'ravel_maintain_last_cycle_completed_timestamp_seconds{mode="maintain"} %d\n'
                        b'ravel_catalog_fold_last_success_timestamp_seconds{mode="maintain",signal="metrics"} 3\n'
                        b'ravel_catalog_fold_last_success_timestamp_seconds{mode="maintain",signal="logs"} %d\n' % (done, fold))
            return
        n = 5 if polls[0] > 1 else 0
        self.answer(b'ravel_maintain_last_cycle_completed_timestamp_seconds{mode="maintain"} %d\n' % n)

    def do_POST(self):
        self.rfile.read(int(self.headers["content-length"]))
        strict = self.headers["x-ravel-ingest-mode"] == "strict"
        self.answer(token="tok" if strict and self.headers["authorization"] == "Bearer good" else None)


s = http.server.HTTPServer(("127.0.0.1", 0), H)
with open(sys.argv[1] + ".new", "w") as f:
    f.write("http://127.0.0.1:%d" % s.server_port)
os.rename(sys.argv[1] + ".new", sys.argv[1])
s.serve_forever()
EOP
# shellcheck disable=SC2034  # read by spawn in drill-lib.sh
LIFE=5m
spawn "$TMP/fake" python3 "$TMP/fake.py" "$TMP/url"
FAKE_PID=$(cat "$TMP/fake.pid")
for _ in $(seq 1 100); do
  [ ! -s "$TMP/url" ] || break
  sleep 0.1
done
URL=$(cat "$TMP/url")

python3 "$JUDGE" scrape --url "$URL/late" --out "$TMP/late" --after-fold 20
has "$TMP/late" "} 8" "scrape: --after-fold waits for a pass that started after the logs fold"

read -r at process offset moved < <(python3 "$JUDGE" clock --step window --process store --url "$URL/health" --offset 5130)
if [ "$at $process $offset" = "window store 5130" ] && [ "${moved#-}" -le 2 ]; then
  ok "clock: the reading is the store's own time, not the offset it should have"
else
  bad "clock: read '$at $process $offset $moved' off a store that did not move"
fi
if [ "$(python3 "$JUDGE" write --url "$URL" --token good --seq 1)" = tok ]; then ok "write: a strict write prints its token"; else bad "write"; fi
if python3 "$JUDGE" write --url "$URL" --token other --seq 1 > "$TMP/o" 2>&1; then
  bad "write: an answer with no commit token was accepted"
else
  ok "write: an answer with no commit token fails"
fi
python3 "$JUDGE" scrape --url "$URL" --out "$TMP/scraped" --after-pass 20
has "$TMP/scraped" "} 5" "scrape: --after-pass waits for a completed pass"
if grep -qE '^# at [0-9]+$' "$TMP/scraped"; then ok "scrape: the file starts with the server's time"; else bad "scrape: no time"; fi

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
