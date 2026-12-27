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

LEGS="walk corrected walk-fold walk-index corrected-index late-write erasure"
for LEG in $LEGS; do bash "$DRILL" plan --leg "$LEG" > "$TMP/$LEG.steps"; done

# Canned records of a passing run, changed by EDIT, python run with:
#   keys    {listing name: set of keys}
#   scrapes {name: [server time, {site: count}]}
#   logs    {server name: [line]}
#   clock   [[step, process, offset, moved]]
#   probe   what the store answered to the old role's LIST
#   heads   {HEAD reading: {snapshot part: [data key]}, or None for no HEAD,
#           or the lines themselves} (walk-fold)
#   compat  {family: active version}, what `compat status --json` shows
#   files   {name: [line]}: the other files of the run
#   P, H    the hashes of the plain and the held tenant
cat > "$TMP/canned.py" << 'EOP'
import json, os, sys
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


def index_put(process):
    """What came of the index of the output that maintain process compacts:
    None when its build is off, else refused or published. From the steps, so
    that a changed drill changes the run."""
    at = next(i for i, s in enumerate(steps) if s[:2] == ["maintain-up", process])
    if ["activate", "didx", "1"] not in steps[:at] or "--count-index-build=false" in steps[at]:
        return None
    return "published" if steps[at][2] == "new-maintain" else "refused"


# A bucket the build under test compacts: two commits, a record, a part and the
# key of its index.
def bucket(hour, n):
    commits = {key(P, "c/0001/%s/%s.cmt" % (hour, U % i)) for i in (n, n + 1)}
    data = {key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % i)) for i in (n, n + 1)}
    record = key(P, "c/0001/%s/l1.fedcba9876543210.cmt" % hour)
    return commits | data, record, key(P, "l1/0001/%s/c.0000.d.rseg" % hour), key(
        P, "cidx/0001/%s/fedcba9876543210.0011223344556677.cidx" % hour)


if leg == "walk":
    NL, NR, NP, NI = bucket("20270119T14", 6)
    keys["phase-inert"] = keys["phase-upgrade-refused"] | NL | {NR, NP}
    keys["phase-access-returns"] = AFTER | NL | {NR, NP}
elif leg in ("walk-index", "corrected-index"):
    # What v0.39.0 kept expires here with the rest; Z is kept instead.
    NL, NR, NP, NI = bucket("20270117T00", 6)
    Z, ZD = key(P, "c/0001/20270120T00/%s.cmt" % (U % 8)), key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % 8))
    INDEX = {NI} if index_put("index-build") == "published" else set()
    TOMBS |= {key(P, "c/0001/%s/retire.tmb" % h) for h in ("20270116T23", "20270117T00")}
    MARKS |= {key(P, "maint/unn/0001/%s/retire.unn" % h) for h in ("20270116T23", "20270117T00")}
    keys["phase-index-built"] = keys["phase-old"] | NL | {NR, NP} | INDEX
    keys["expiry"] = keys["phase-index-built"] | TOMBS | {HT}
    keys["kept"] = keys["expiry"] | {Z, ZD}
    # The compaction's inputs are past their own window before the last step.
    keys["horizon"] = (keys["kept"] | MARKS | {HM}) - NL
    AFTER = {Z, ZD, HT, HM} | HELD
    keys["phase-corrected"] = set(AFTER)
    if leg == "walk-index":
        del keys["phase-corrected"]
        keys["phase-index-refused"] = AFTER | TOMBS | MARKS | INDEX
        keys["phase-access-returns"] = set(AFTER)
elif leg == "corrected":
    keys["phase-corrected"] = set(AFTER)

files = {}
if leg == "late-write":
    # The writes that land in hour 10: commit record and data object of each.
    LATE = {name: {key(P, "c/0001/20270115T10/%s.cmt" % (U % n)), key(P, "l0/0001/%s.0123456789abcdef.rseg" % (U % n))}
            for name, n in (("early", 6), ("mid", 7), ("after", 8))}
    (TL,), (ML,) = ([k for k in marks if "/20270115T10/" in k] for marks in (TOMBS, MARKS))
    files.update(("late." + name, sorted(k, reverse=True)) for name, k in LATE.items())
    keys["landed-early"] = keys["expiry"] | LATE["early"]
    keys["horizon"] |= LATE["early"]
    keys["landed-mid"] = keys["horizon"] | LATE["mid"]
    keys["window"] = set(AFTER)
    keys["landed-after"] = AFTER | LATE["after"]
    keys["late-retire"] = keys["landed-after"] | {TL}
    keys["late-horizon"] = keys["late-retire"] | {ML}
    keys["phase-late-write"] = set(AFTER)
elif leg == "erasure":
    HEADS = {"t/%s/catalog/l/HEAD" % t for t in (P, H)}
    REQ, REQ2 = (key(P, "del/00005571-0000-4000-8000-00000000000%d.dreq" % n) for n in (1, 2))
    DONE, DONE2 = (k.replace(".dreq", ".done") for k in (REQ, REQ2))

    def rewrite(hour, h16):
        return key(P, "c/0001/%s/rw.%s.cmt" % (hour, h16)), key(P, "l1/0001/%s/%s.0000.aaaaaaaaaaaaaaaa.rseg" % (hour, h16))

    (R1, RP1), (R2, _), (R3, _) = (
        rewrite(h, c * 16) for h, c in (("20270115T08", "1"), ("20270115T10", "2"), ("20270116T23", "3")))
    REWRITTEN = {R1, RP1, R2, R3}
    # What the rewrites replace, and the marker each waits on.
    REPLACED = OLDS | {K, KD}
    UNN = {key(P, "maint/unn/0001/%s/rw.x.unn" % h) for h in ("20270115T08", "20270115T10", "20270116T23")}
    keys["phase-old"] |= HEADS
    keys["submitted"] = keys["phase-old"] | {REQ}
    keys["rewritten"] = keys["submitted"] | REWRITTEN
    keys["completed"] = keys["rewritten"] | {DONE}
    keys["erase-horizon"] = keys["completed"] | UNN
    keys["phase-erasure"] = keys["completed"] - REPLACED - {REQ}
    NL, NR, NP, NI = bucket("20270118T04", 6)
    R4, RP4 = rewrite("20270118T04", "4" * 16)
    # A request completes in a process that passes before and after a fold. From
    # the steps, so that a changed drill changes the run.
    at = {name: i for i, name in enumerate(" ".join(s) for s in steps)}
    folds = [i for i, s in enumerate(steps) if s == ["fold-by-hand"]]
    FOLDED = any(at["first-pass erasing"] < i < at["passes erasing 3"] for i in folds)
    COMPLETE2 = any(at["one-pass missing-rewrite"] < i < at["remove-part split phase-erasure"] for i in folds)
    keys["split"] = keys["phase-erasure"] | NL | {NR, NP, R4, RP4, REQ2}
    keys["removed"] = keys["split"] - {RP4}
    keys["phase-missing-part"] = set(keys["removed"])
    heads = {
        "superseded.plain": {part(P, 1): [XP, YD]},
        "old.plain": {part(P, 2): [XP, YD]},
        "old.held": {part(H, 2): [HD]},
        "erased.plain": {part(P, 3): [RP1]},
    }
    files["fold.json"] = [json.dumps({"no_op": False, "refold_hours_relisted": 2, "refold_hours_not_named": 1})]
    files["erase-verify"] = ["0"]
    if not FOLDED:
        # Nothing completes, so nothing is replaced and the request stays.
        del files["fold.json"]
        files["erase-verify"] = ["5"]
        heads["erased.plain"] = heads["old.plain"]
        for name in ("completed", "erase-horizon"):
            keys[name].discard(DONE)
    if COMPLETE2:
        for name in ("removed", "phase-missing-part"):
            keys[name].add(DONE2)
    files["erase-status"] = ["store: s3", "%s: COMPLETED" % REQ[-41:-5],
                             "  per-bucket dropped counts (3 bucket(s), 3 record(s) total):"]

clock, offset, jumps = [], 0, {}
for s in steps:
    if s[0] == "jump":
        offset += int(s[2])
        jumps[s[1]] = T0 + offset
    elif s[0] == "proof":
        for process in ["store"] + s[2:]:
            clock.append([s[1], process, offset, offset])
# The jump before the refused pass, or before the last one of corrected.
last = jumps.get("window", T0 + offset)


def line(level, msg, tenant, shard, rest):
    return "2027-01-19T00:00:00Z %s ravel_server::maintain: maintenance: %s tenant=%s signal=Logs shard=%d %s" % (
        level, msg, tenant, shard, rest)


def done(tenant, shard, retired, blocked=0, compacted=0):
    return line("INFO", "retention + compaction pass complete", tenant, shard,
                "retired=%d compacted=%d blocked_by_pinned_window=%d unnamed_markers_written=0" % (retired, compacted, blocked))


def index_lines(process):
    """The lines of crates/ravel-maintain/src/publish.rs and, for a build that
    is off, of services/ravel-server/src/count_index_build.rs."""
    at = "signal=Logs shard=1 ingest_hour_bucket=499998"
    return {
        None: ["2027-01-19T00:00:00Z INFO ravel_server::count_index_build: count index build off: didx is not active"],
        "refused": [
            "2027-01-19T00:00:00Z WARN ravel_maintain::publish: count index PUT failed key=%s error=access denied: S3" % NI,
            "2027-01-19T00:00:00Z WARN ravel_maintain::publish: count index not published; the compaction record is "
            "published without it %s reason=put_failed" % at],
        "published": ["2027-01-19T00:00:00Z INFO ravel_maintain::publish: count index published; the compaction record "
                      "names it %s key=%s size=900 reput=false" % (at, NI)],
    }[index_put(process)]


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


def refused_rewrite(record, gone):
    """The WARN line of services/ravel-server/src/maintain.rs with the message
    of RewriteLiveRecordPartMissing (crates/ravel-maintain/src/error.rs)."""
    return line("WARN", "erasure rewrite of a bucket failed; no completion written this tick, retried next tick", P, 1,
                'hour=500060 error=erasure rewrite of bucket "%s" found its live rewrite record "%s" naming at least one '
                'pending erasure request, whether or not that request still overlaps the event times of the parts the '
                'record kept, but part "%s", which that record names, is absent. Going on could let a request'
                % (record.rsplit("/", 1)[0], record, gone))


def erased(deferred, rewritten=0, applied=1):
    return ("2027-01-19T00:00:00Z INFO ravel_server::maintain: maintenance: erasure rewrite pass complete tenant=%s "
            "signal=Logs pending=1 rewritten=%d claim_backoffs=0 claims_lost=0 claims_acquired=0 already_applied=%d "
            "out_of_scope=0 not_sealed=0 blocked_by_unwritable_object=0 deferred=%s catalog_blocked=0"
            % (P, rewritten, applied, str(deferred).lower()))


def completed():
    return ("2027-01-19T00:00:00Z INFO ravel_server::maintain: maintenance: erasure request complete; .done written "
            "tenant=%s signal=Logs request_id=x" % P)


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
        "inert": index_lines("inert") + [done(P, 0, 0), done(P, 1, 2, compacted=1), done(P, 2, 0), done(H, 1, 1), done(P, 1, 2)],
        "returns": [done(P, 1, 2), done(H, 1, 1)] + SWEPT,
    }
    scrapes = {
        "refused.before": [last + 40, {"retention": 0, "sweep": 0, "gc": 0}],
        "refused.after": [last + 62, {"retention": 2, "sweep": 6, "gc": 0}],
        "returns.after": [last + 90, {"retention": 0, "sweep": 0, "gc": 0}],
    }
elif leg == "erasure":
    IDLE = [done(P, 1, 0), done(H, 1, 0)] + SWEPT
    REFUSED = [refused_rewrite(R4, RP4), erased(True, applied=0)]
    logs = {
        "erasing": IDLE + [erased(False, 3, 0), erased(False, applied=3), erased(False, applied=3), completed()],
        "erase-horizon": list(IDLE), "erase-window": list(IDLE),
        "missing-rewrite": [done(P, 1, 0, compacted=1)] + IDLE + [erased(False, 1, 0)],
        "missing": IDLE + IDLE if COMPLETE2 else IDLE + REFUSED + IDLE + REFUSED,
    }
    scrapes = {n + ".after": [last, {"retention": 0, "sweep": 0, "gc": 0}] for n in logs}
else:
    names = ["expiry", "horizon", "window"] + ["late-retire", "late-horizon", "late-window"] * (leg == "late-write")
    logs = {n: [done(P, 1, 2), done(H, 1, 1)] + SWEPT for n in names}
    if leg.endswith("-index"):
        logs = {n: [done(P, 1, 4), done(H, 1, 1)] + SWEPT for n in logs}
        logs["index-build"] = index_lines("index-build") + [done(P, 1, 0, compacted=1), done(H, 1, 0)] + SWEPT
    scrapes = {n + ".after": [last, {"retention": 0, "sweep": 0, "gc": 0}] for n in logs}
    if leg == "walk-index":
        logs["returns"] = [done(P, 1, 4), done(H, 1, 1)] + SWEPT
        scrapes["window.before"] = [last + 40, {"retention": 0, "sweep": 0, "gc": 0}]
        scrapes["window.after"] = [last + 62, {"retention": 2, "sweep": 6, "gc": 0}]
        scrapes["returns.after"] = [last + 90, {"retention": 0, "sweep": 0, "gc": 0}]
compat = {"rseg": 9, "compaction-record": 1, "rewrite-record": 1}
compat.update((s[1], int(s[2])) for s in steps if s[0] == "activate")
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
if ["compat-status"] in steps:
    save("compat", [json.dumps({"outcome": "status", "families": [
        {"family": f, "active_write_version": v} for f, v in compat.items()]})])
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
for name, lines in files.items():
    save(name, lines)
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
has "$TMP/o" "DRILL PASS leg=walk rows=59" "walk has 59 rows"
case_rows corrected "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=corrected rows=32" "corrected has 32 rows"
case_rows walk-fold "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=walk-fold rows=65" "walk-fold has 65 rows"
case_rows walk-index "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=walk-index rows=51" "walk-index has 51 rows"
case_rows corrected-index "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=corrected-index rows=41" "corrected-index has 41 rows"
case_rows late-write "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=late-write rows=49" "late-write has 49 rows"
case_rows erasure "" "a good run passes every row" ""
has "$TMP/o" "DRILL PASS leg=erasure rows=59" "erasure has 59 rows"

# The figures and the function that compares them, from the drill itself.
eval "$(grep -E '^(SHARDS|[A-Z]+_WRITES|TENANTS|[A-Z]+_BUCKETS|ADMIN_CALLS|PHASES_[A-Z]+)=' "$DRILL")"
eval "$(sed -n '/^refused_leg() {/,/^}/p; /^erasure_figures() {/,/^}/p; /^stated_figures() {/,/^}/p; /^figure_rows() {/,/^}/p' "$DRILL")"
# every_figure NAME AWK: with every figure of the report changed by AWK, every
# figure row fails.
every_figure() {
  local n failed
  for LEG in $LEGS; do
    # shellcheck disable=SC2034  # read by stated_figures
    case "$LEG" in
      walk) PHASES=$PHASES_WALK ;;
      corrected) PHASES=$PHASES_CORRECTED ;;
      walk-fold) PHASES=$PHASES_FOLD ;;
      walk-index) PHASES=$PHASES_WALKINDEX ;;
      corrected-index) PHASES=$PHASES_CORRECTEDINDEX ;;
      late-write) PHASES=$PHASES_LATEWRITE ;;
      erasure) PHASES=$PHASES_ERASURE ;;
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

# The inert phase is 13 of walk's rows, 46 without it: ten figures, its own
# held-deleted row and two clock rows.
# shellcheck disable=SC2034  # read by stated_figures
LEG=walk PHASES=$PHASES_WALK
n=$(stated_figures | grep -cE '^(inert-|active-|held-deleted-inert )' || true)
c=$(grep -cE '^proof inert' "$TMP/walk.steps" || true)
if [ "$n" -eq 11 ] && [ "$c" -eq 2 ]; then ok "walk: the inert phase adds 13 rows"; else bad "walk: the inert phase adds $n figures and $c clock rows"; fi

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

# The other lines the maintain loop logs for work it left out.
failure_case() {
  echo "maintenance: $1; x" >> "$TMP/failure-lines"
  case_rows walk "new-failed-passes" "a failure line of the maintain loop: $1" "logs['refused'].append(\"ERROR ravel_server::maintain: maintenance: $1; x\")"
}
failure_case "tenant discovery failed"
failure_case "legal hold refresh failed"
failure_case "shard_count provisioning check failed"
failure_case "shard-generation history read failed"
failure_case "retention window read failed"
failure_case "hour listing for a shard scanned elsewhere failed"
failure_case "compaction conservation gate aborted a publish"
failure_case "compaction claim renewal failed with a store error"
failure_case "query-audit retention sweep failed"
failure_case "query-audit compaction pass failed"
failure_case "query-audit input-cleanup sweep failed"
failure_case "loop task panicked"
failure_case "loop task died outside the cycle guard"
failure_case "alerts shard orphan sweep failed"
failure_case "orphan GC mass-orphan circuit breaker tripped"
failure_case "erasure rewrite could not list a shard's buckets"
failure_case "erasure rewrite of a bucket failed"
failure_case "pending erasure request listing failed"
failure_case "erasure completion resolution failed"
failure_case "erasure completion could not determine every rewrite record"
failure_case "erasure .done write failed"

fold_failure_case() {
  echo "$1; x" >> "$TMP/failure-lines"
  case_rows walk "new-failed-passes" "a failure line of the fold loop: $1" "logs['refused'].append(\"WARN ravel_server::fold: $1; x\")"
}
fold_failure_case "catalog fold failed"
fold_failure_case "catalog fold: tenant discovery failed"
fold_failure_case "catalog fold: loop task panicked"
fold_failure_case "catalog fold refused"

# Each string of the two tuples has a case above that fails without it. The
# cases record the lines they were given; a string no line holds has no case.
if python3 - "$HERE" "$TMP/failure-lines" << 'EOP'
import sys
sys.dont_write_bytecode = True
sys.path.insert(0, sys.argv[1])
import retention_drill as d
lines = open(sys.argv[2]).read().splitlines()
hits = {m: sum(m in s for s in lines) for m in (*d.MAINTAIN_FAILED, *d.FOLD_FAILED)}
alone = [s for s in lines if sum(m in s for m in (d.PASS_FAILED, d.SWEEP_FAILED, *d.MAINTAIN_FAILED, *d.FOLD_FAILED)) != 1]
print("without a case: %s; matched by more or less than one string: %s" % ([m for m, n in hits.items() if n < 1], alone))
sys.exit(1 if alone or not all(hits.values()) else 0)
EOP
then ok "every failure string of the judge has a case that only it matches"; else bad "a failure string of the judge has no case"; fi

# --- inert -------------------------------------------------------------------

case_rows walk "inert-index-objects" "inert: an index object exists under cidx/" "keys['phase-inert'].add(NI)"
case_rows walk "inert-index-objects" "inert: another object exists under cidx/, of the held tenant" \
  "keys['phase-inert'].add(NI.replace(P, H) + '.tmp')"
case_rows walk "inert-index-puts-refused inert-unindexed-outputs" "inert: no index PUT was attempted" \
  "logs['inert'] = [s for s in logs['inert'] if 'count index' not in s]"
case_rows walk "inert-index-puts-refused" "inert: the PUT failed for another reason" \
  "logs['inert'] = [s.replace('access denied', 'timeout') for s in logs['inert']]"
case_rows walk "inert-unindexed-outputs" "inert: the index was abandoned before its PUT, and one PUT line is left" \
  "logs['inert'] = [s.replace('reason=put_failed', 'reason=encode_budget') for s in logs['inert']]"
case_rows walk "inert-index-puts-refused" "inert: a second PUT was refused" "logs['inert'].append(logs['inert'][0])"
case_rows walk "inert-compacted inert-compaction-records inert-parts" "inert: compaction did not complete" \
  "[keys[n].difference_update({NR, NP}) for n in ('phase-inert', 'phase-access-returns')]
logs['inert'] = [s.replace('compacted=1', 'compacted=0') for s in logs['inert']]"
case_rows walk "inert-parts" "inert: the compaction left no part" "keys['phase-inert'] -= {NP}"
case_rows walk "active-didx" "inert: didx was not activated" "del compat['didx']"
case_rows walk "active-compaction-record" "inert: compaction-record stopped at 2" "compat['compaction-record'] = 2"
case_rows walk "held-deleted-inert" "inert: one held object deleted" "keys['phase-inert'] -= {HD}"
case_rows walk "new-failed-passes" "inert: the refused PUT failed the pass" "logs['inert'].append(denied(P, 1))"

# --- the index legs ----------------------------------------------------------

case_rows walk-index "refused-index-objects" "a .cidx object was deleted under the old role" "keys['phase-index-refused'] -= {NI}"
case_rows walk-index "end-index-objects" "a .cidx object is left after access returned" "keys['phase-access-returns'].add(NI)"
ONE_MORE="[v.add(NI.replace('.0011', '.1111')) for n, v in keys.items() if NI in v]"
case_rows walk-index "index-objects refused-index-objects" "one .cidx object too many" "$ONE_MORE"
case_rows walk-index "index-objects refused-index-objects" "no .cidx object" "[v.discard(NI) for v in keys.values()]"
case_rows walk-index "deleted-parts" "the indexed part stayed under the old role" "keys['phase-index-refused'].add(NP)"
case_rows walk-index "refused-swept-partial refused-tombstones" "the index bucket's tombstone went in spite of the refusal" \
  "keys['phase-index-refused'] -= {key(P, 'c/0001/20270117T00/retire.tmb')}"
case_rows walk-index "alert refusals-retention refusals-sweep" "no refusal in the window pass" \
  "scrapes['window.after'][1].update(retention=0, sweep=0)"
case_rows walk-index "kept-deleted" "a log that had not expired is gone" "keys['phase-access-returns'] -= {Z}"
case_rows walk-index "fixture-kept" "no log outlives the leg" "keys['kept'] -= {Z, ZD}"
case_rows walk-index "end-markers end-tombstones" "the index bucket was not retired" \
  "keys['phase-access-returns'] |= {key(P, 'c/0001/20270117T00/retire.tmb'), key(P, 'maint/unn/0001/20270117T00/retire.unn')}"
case_rows walk-index "new-failed-passes" "a sweep failed while the index was built" "logs['index-build'].append(sweep_failed(P, 2))"
case_rows corrected-index "refusals-sweep" "one refusal counted" "scrapes['horizon.after'][1].update(sweep=1)"
case_rows corrected-index "refusals-retention" "one refusal counted by the process that built the index" \
  "scrapes['index-build.after'][1].update(retention=1)"
case_rows corrected-index "end-index-objects" "one .cidx object left" "keys['phase-corrected'].add(NI)"
case_rows corrected-index "index-objects" "one .cidx object too many" "$ONE_MORE"
case_rows corrected-index "held-deleted-corrected" "one held object deleted" "keys['phase-corrected'] -= {HC}"
case_rows corrected-index "new-sweeps-complete" "one shard's sweep never finished" "logs['window'].remove(swept(H, 0))"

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
  maintain_up name bin user "${2:-}" "${@:3}"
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
flags_case "walk-index: a maintain process does not fold" " --disable-fold " "--fold-interval-secs" walk-index 10
flags_case "corrected-index: a maintain process does not fold" " --disable-fold " "--fold-interval-secs" corrected-index 10
flags_case "late-write: a maintain process does not fold" " --disable-fold " "--fold-interval-secs" late-write 10
flags_case "erasure: a maintain process folds" " --fold-interval-secs 10 " "--disable-fold" erasure 10
flags_case "erasure: one with no interval folds at the default" " --retention-default 72h " "fold" erasure
flags_case "corrected: a maintain process does not fold" " --disable-fold " "--fold-interval-secs" corrected 10
flags_case "a further flag reaches the server, last" " --maintain-interval-secs 20 --count-index-build " "--fold-interval-secs" walk-index "" --count-index-build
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

# --- late-write --------------------------------------------------------------

case_rows late-write "late-early-kept" "early: deleted inside the horizon, when the rule keeps it" "keys['horizon'] -= LATE['early']"
case_rows late-write "late-early-left" "early: kept when the bucket was due" "keys['window'] |= LATE['early']"
case_rows late-write "late-mid-left" "mid: kept when the bucket was due" "keys['window'] |= LATE['mid']"
case_rows late-write "late-after-kept" "after: deleted by the pass that writes its tombstone" "keys['late-retire'] -= LATE['after']"
case_rows late-write "late-after-kept-horizon" "after: deleted by the pass that writes its marker" "keys['late-horizon'] -= LATE['after']"
case_rows late-write "late-after-left" "after: kept when its bucket was due" "keys['phase-late-write'] |= LATE['after']"
case_rows late-write "late-early-left" "early: one object of two left" "keys['window'].add(min(LATE['early']))"
case_rows late-write "late-mid-left" "mid: one object of two left" "keys['window'].add(min(LATE['mid']))"
case_rows late-write "late-after-left" "after: one object of two left" "keys['phase-late-write'].add(min(LATE['after']))"
case_rows late-write "late-early-kept" "early: one object of two kept" "keys['horizon'].discard(min(LATE['early']))"
case_rows late-write "late-after-landed late-early-landed late-mid-landed" "no write landed" \
  "keys['landed-early'] -= LATE['early']; keys['landed-mid'] -= LATE['mid']; keys['landed-after'] -= LATE['after']"
case_rows late-write "late-early-tombstone tombstones-written" "early: the write landed before the tombstone" "keys['expiry'].discard(TL)"
case_rows late-write "end-tombstones late-window-tombstones" "a tombstone stayed after the window pass" \
  "keys['window'].add(TL); keys['phase-late-write'].add(TL)"
case_rows late-write "late-after-tombstones" "after: the next pass wrote no tombstone" "keys['late-retire'].discard(TL)"
case_rows late-write "late-after-markers" "after: no marker past the horizon" "keys['late-horizon'].discard(ML)"
case_rows late-write "fixture-kept kept-deleted late-withheld" "a withheld object was in the bucket all along" "keys['phase-old'].add(min(LATE['mid']))"
case_rows late-write "deleted-data-objects" "the window pass left a data object of the fixture" "keys['window'].add(YD)"
case_rows late-write "kept-deleted" "a log that had not expired is gone" "keys['phase-late-write'] -= {K}"
case_rows late-write "new-failed-passes" "a sweep failed in the pass after the last landing" "logs['late-retire'].append(sweep_failed(P, 2))"
case_rows late-write "refusals-retention" "one refusal in the last pass" "scrapes['late-window.after'][1].update(retention=1)"

# --- erasure -----------------------------------------------------------------

case_rows erasure "erase-verify-exit" "erase verify found an object still served" "files['erase-verify'] = ['4']"
case_rows erasure "erase-verify-exit" "erase verify found the request pending" "files['erase-verify'] = ['5']"
case_rows erasure "erase-folds" "the fold was a no-op" "files['fold.json'] = [files['fold.json'][0].replace('false', 'true')]"
case_rows erasure "erase-relisted" "the fold re-listed one hour of two" "files['fold.json'] = [files['fold.json'][0].replace('relisted\": 2', 'relisted\": 1')]"
case_rows erasure "erase-folds erase-relisted" "the fold left no report" "del files['fold.json']"
case_rows erasure "erase-head-superseded" "HEAD still names one erased log" "heads['erased.plain'][part(P, 3)].append(YD)"
case_rows erasure "erase-head-rewritten erase-head-superseded" "HEAD is the one from before the fold" "heads['erased.plain'] = heads['old.plain']"
case_rows erasure "erase-head-rewritten" "HEAD lost the rewritten part" "heads['erased.plain'] = {part(P, 3): []}"
case_rows erasure "erase-superseded-left" "one replaced object is left" "keys['phase-erasure'].add(KD)"
case_rows erasure "erase-superseded-kept" "a replaced object went inside its window" "keys['erase-horizon'].discard(YD)"
case_rows erasure "erase-requests-left" "the request was not swept" "keys['phase-erasure'].add(REQ)"
case_rows erasure "erase-done" "no completion after the fold" "keys['completed'].discard(DONE)"
case_rows erasure "erase-done-before-fold" "a completion before the fold" "keys['rewritten'].add(DONE)"
case_rows erasure "erase-rewrites erase-rewrites-left" "one bucket was not rewritten" "[v.discard(R3) for v in keys.values()]"
case_rows erasure "erase-dropped-rows" "one row fewer erased" "files['erase-status'][2] = files['erase-status'][2].replace('3 record', '2 record')"
case_rows erasure "erase-requests" "no request" "keys['submitted'].discard(REQ)"
case_rows erasure "head-names-expiring" "HEAD named one log of two before the request" "heads['old.plain'] = {part(P, 2): [XP]}"
case_rows erasure "new-failed-passes" "the first pass could not rewrite a bucket" "logs['erasing'].insert(0, refused_rewrite(R1, RP1))"
case_rows erasure "end-tombstones" "a bucket was retired" "keys['phase-missing-part'].add(sorted(TOMBS)[0])"
case_rows erasure "held-deleted-erasure" "a held object is gone" "keys['phase-erasure'] -= {HD}"

# --- missing-part ------------------------------------------------------------

case_rows erasure "missing-passes-deferred missing-refusals missing-refused-second" "the refusal on the first pass only" \
  "logs['missing'] = IDLE + REFUSED + IDLE + [erased(False)]"
case_rows erasure "missing-passes missing-passes-deferred missing-refusals missing-refused-second" "one pass only" \
  "logs['missing'] = IDLE + REFUSED"
case_rows erasure "missing-refused-first missing-refused-second" "two refusals in one pass are not one in each" \
  "logs['missing'] = IDLE + [erased(True)] + [REFUSED[0]] + REFUSED"
case_rows erasure "missing-completions missing-passes-deferred missing-refusals missing-refused-first missing-refused-second" \
  "the pass completed the request" "logs['missing'] = IDLE + [erased(False), completed(), erased(False)]"
case_rows erasure "missing-completions" "a .done is there" "keys['phase-missing-part'].add(DONE2)"
case_rows erasure "missing-other-failures missing-refused-first missing-refused-second" "the rewrite failed for another reason" \
  "logs['missing'] = [s.replace('is absent', 'is unreadable') for s in logs['missing']]"
case_rows erasure "missing-other-failures missing-refused-first missing-refused-second" "another part is the one that is absent" \
  "logs['missing'] = [s.replace(RP4, NP) for s in logs['missing']]"
case_rows erasure "missing-other-failures" "another failure line beside the refusal" "logs['missing'].append(sweep_failed(P, 2))"
case_rows erasure "missing-other-failures" "a completion error beside the refusal" \
  "logs['missing'].append(line('WARN', 'erasure completion resolution failed; no completion', P, 1, 'error=x'))"
case_rows erasure "missing-other-failures missing-refusals" "a second bucket failed too" "logs['missing'].append(refused_rewrite(R1, RP1))"
case_rows erasure "missing-other-deleted" "another object of the bucket was deleted" "keys['phase-missing-part'].discard(NP)"
case_rows erasure "missing-other-deleted" "the rewrite record was deleted" "keys['phase-missing-part'].discard(R4)"
case_rows erasure "missing-removed" "the part was still there" "[keys[n].add(RP4) for n in ('removed', 'phase-missing-part')]"
case_rows erasure "missing-removed" "the helper removed the compaction's part" "keys['removed'] = keys['split'] - {NP}; keys['phase-missing-part'] = set(keys['removed'])"
case_rows erasure "missing-request-left" "the request is gone" "keys['phase-missing-part'].discard(REQ2)"
case_rows erasure "new-sweeps-complete" "one shard's sweep never finished" "logs['missing'] = [s for s in logs['missing'] if s != swept(H, 0)]"
case_rows erasure "new-failed-passes" "the pass that publishes the rewrite failed" "logs['missing-rewrite'].append(sweep_failed(P, 0))"
# The two ids are in the drill and in its judge.
if [ "$(sed -n 's/^\(ERASE_ID\|MISSING_ID\) *= *"\{0,1\}\([0-9a-f-]*\)"\{0,1\}$/\1 \2/p' "$DRILL")" = \
  "$(sed -n 's/^\(ERASE_ID\|MISSING_ID\) *= *"\{0,1\}\([0-9a-f-]*\)"\{0,1\}$/\1 \2/p' "$JUDGE")" ]; then
  ok "erasure: the drill and its judge have the same request ids"
else
  bad "erasure: the request ids differ"
fi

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

# mutated PYTHON [LEG]: the plan of a copy of the drill whose source s PYTHON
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
  bash "$TMP/copy/scripts/compat/retention-upgrade-drill.sh" plan --leg "${2:-walk}" > "$TMP/moved.steps"
}
mutated "s = s.replace(line, '').replace('  qualify\n', '  qualify\n' + line)"
case_rows walk "admin-calls-after-jump" "steps: a user created after the first jump" "" "$TMP/moved.steps"
mutated "s = s.replace(line, '')"
case_rows walk "admin-calls" "steps: a user never created" "" "$TMP/moved.steps"

mutated "s = s.replace('maintain_up inert \"\$NEW\" old-maintain', 'maintain_up inert \"\$NEW\" old-maintain \"\" --count-index-build=false')"
case_rows walk "inert-index-puts-refused inert-unindexed-outputs" "steps: inert with the index build switched off" "" "$TMP/moved.steps"
mutated "s = s.replace('  activate didx 1\n', '')"
case_rows walk "active-didx inert-index-puts-refused inert-unindexed-outputs" "steps: inert with didx never activated" "" "$TMP/moved.steps"
mutated "s = s.replace('maintain_up index-build \"\$NEW\" new-maintain', 'maintain_up index-build \"\$NEW\" old-maintain')" walk-index
case_rows walk-index "index-objects refused-index-objects" "steps: the index built under the old role" "" "$TMP/moved.steps"

mutated "s = s.replace('  fold_by_hand\n', '')" erasure
case_rows erasure "erase-done erase-folds erase-head-rewritten erase-head-superseded erase-relisted erase-verify-exit" \
  "steps: the erasure without the fold" "" "$TMP/moved.steps"
# The part of a rewrite whose request had completed: nothing is refused.
mutated "s = s.replace('  remove_part split', '  maintain_up completing \"\$NEW\" new-maintain\n  first_pass completing\n  fold_by_hand\n  passes completing 3\n  remove_part split')" erasure
case_rows erasure "missing-completions missing-passes missing-passes-deferred missing-pending missing-refusals missing-refused-first missing-refused-second" \
  "steps: the part removed is one of a completed rewrite" "" "$TMP/moved.steps"

# Every process that signs a request starts under the offset: the store, a
# server, ravel-cli four times, the S3 helper and the writer.
grep -nE '"\$(OLD_CLI|NEW_CLI|cli|STORE_BIN|bin)" -|"\$STORE_BIN" "|drill_s3\.py" "|\$JUDGE" write' "$DRILL" > "$TMP/starts"
if [ "$(wc -l < "$TMP/starts")" -eq 8 ] && ! grep -qvF '"${CLOCKED[@]}"' "$TMP/starts"; then
  ok "steps: every process that signs a request starts under the offset"
else
  bad "steps: a start outside the offset, or not 8 of them: $(cat "$TMP/starts")"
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
# The last pass by poll of /passes/metrics.
PASSES = [0, 0, 5, 5, 6, 6, 7]
seen = []
objects = {}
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
        if self.path == "/passes/metrics":
            seen.append(1)
            self.answer(b'ravel_maintain_last_cycle_completed_timestamp_seconds{mode="maintain"} %d\n'
                        % PASSES[min(len(seen), len(PASSES)) - 1])
            return
        if self.path.startswith("/b/"):
            if self.path in objects:
                self.answer(objects[self.path])
            else:
                self.send_error(404)
            return
        n = 5 if polls[0] > 1 else 0
        self.answer(b'ravel_maintain_last_cycle_completed_timestamp_seconds{mode="maintain"} %d\n' % n)

    def do_PUT(self):
        objects[self.path] = self.rfile.read(int(self.headers["content-length"]))
        self.answer()

    def do_DELETE(self):
        objects.pop(self.path, None)
        self.answer()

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

python3 "$JUDGE" scrape --url "$URL/passes" --out "$TMP/passes" --after-pass 20 --passes 2
has "$TMP/passes" "} 6" "scrape: --passes 2 waits for the second completed pass"

# s3 ARGS: the S3 helper against the fake server.
s3() { S3_ENDPOINT=$URL AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x python3 -B "$HERE/drill_s3.py" "$@"; }
printf 'bytes\0of an object' > "$TMP/body"
if s3 put b t/k "$TMP/body" && s3 get b t/k "$TMP/got" && cmp -s "$TMP/body" "$TMP/got"; then
  ok "s3: an object is put and read back byte for byte"
else
  bad "s3: put or get"
fi
if s3 rm b t/k && ! s3 get b t/k "$TMP/got" 2> /dev/null; then ok "s3: an object is removed"; else bad "s3: rm"; fi
CODE=0
s3 rm b "" 2> /dev/null || CODE=$?
if [ "$CODE" -eq 64 ]; then ok "s3: a removal without a key is refused"; else bad "s3: rm without a key: exit $CODE"; fi

if python3 -B -c '
import sys
sys.path.insert(0, sys.argv[1])
import drill_payload as pb
plain, marked = pb.otlp_logs(1, 5), pb.otlp_logs(1, 5, "plain-1")
sys.exit(b"subject" in plain or pb.f_bytes(6, pb.kv("subject", "plain-1")) not in marked)' "$HERE"; then
  ok "write: the subject attribute is there only when it is asked for"
else
  bad "write: the subject attribute"
fi

# The keys the drill moves and removes, read off canned listings.
for LEG in late-write erasure; do
  mkdir "$TMP/keys-$LEG"
  python3 "$TMP/canned.py" "$LEG" "$TMP/keys-$LEG" "$TMP/$LEG.steps" ""
done
P=$(cat "$TMP/keys-erasure/plain.hash")
# judge_keys NAME WANT ARGS...: the output of the judge, its lines joined.
judge_keys() {
  local name=$1 want=$2 got
  shift 2
  got=$(python3 "$JUDGE" "$@" --tenant "$P" 2>&1 | paste -sd' ') || true
  if [ "$got" = "$want" ]; then ok "$name"; else bad "$name: '$got', want '$want'"; fi
}
E="$TMP/keys-erasure" L="$TMP/keys-late-write"
judge_keys "hours: the first and last expiring hour, for the fold" "$(($(date -ud '2027-01-15 08:00' +%s) / 3600)) $(($(date -ud '2027-01-15 10:00' +%s) / 3600))" \
  hours --keys "$E/keys.expiring"
judge_keys "written: the data object first, then its commit record" "$(paste -sd' ' "$L/late.mid")" \
  written --keys "$L/keys.landed-mid" --before "$L/keys.horizon"
judge_keys "written: two new writes are refused" "2 data objects and 2 commit records are new" \
  written --keys "$L/keys.landed-mid" --before "$L/keys.expiry"
judge_keys "rewritten: the part of the rewrite, not the compaction's" "t/$P/l/l1/0001/20270118T04/4444444444444444.0000.aaaaaaaaaaaaaaaa.rseg" \
  rewritten --keys "$E/keys.split" --before "$E/keys.phase-erasure"
judge_keys "rewritten: three rewrites are refused" "3 rewrite records are new, with 1 parts" \
  rewritten --keys "$E/keys.rewritten" --before "$E/keys.phase-old"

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
