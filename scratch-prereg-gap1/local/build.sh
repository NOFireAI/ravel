#!/bin/bash
# rgap1 build: plain then MUTANTS=1 catalog-maintenance images at /home/builder/wt/rgap1.
# Run as root under systemd-run. Writes build.log, build-plain.log, build-mut.log, build.rc, images-built.txt.
set -u
L=/home/builder/logs/rgap1
W=/home/builder/wt/rgap1
export HOME=/root PATH=/root/.local/bin:/root/.cargo/bin:/usr/local/bin:/usr/bin:/bin
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0=$W
exec > "$L/build.log" 2>&1
cd "$W" || { echo 99 > "$L/build.rc"; exit 1; }
echo "HEAD $(git rev-parse HEAD) dirty=$(git status --porcelain --untracked-files=no | wc -l)"
imgs() {
    for t in server:catalog-maintenance driver:catalog-maintenance server:catalog-maintenance-mutants driver:catalog-maintenance-mutants; do
        echo "IMAGE ravel-antithesis-$t $(docker image inspect -f '{{.Id}} {{index .Config.Labels "org.ravel.antithesis.ref"}} {{index .Config.Labels "org.ravel.antithesis.features"}}' ravel-antithesis-$t 2>&1)"
    done
}
echo "=== before $(date -u +%FT%TZ)"; imgs
echo "=== plain start $(date -u +%FT%TZ)"
antithesis/catalog-maintenance/scripts/build.sh all > "$L/build-plain.log" 2>&1
p=$?
echo "=== plain end $(date -u +%FT%TZ) rc=$p"
m=98
if [ $p -eq 0 ]; then
    echo "=== mutants start $(date -u +%FT%TZ)"
    MUTANTS=1 antithesis/catalog-maintenance/scripts/build.sh all > "$L/build-mut.log" 2>&1
    m=$?
    echo "=== mutants end $(date -u +%FT%TZ) rc=$m"
fi
imgs | tee "$L/images-built.txt"
df -h / | tail -1
rc=$(( p != 0 || m != 0 ))
echo "$p $m" > "$L/build.rc"
echo "BUILD-DONE rc=$rc"
