#!/bin/bash
# rgap1 lr-mut: the catalog/head-names-unwritten-part mutant local-run.sh at /home/builder/wt/rgap1.
# Run as root under systemd-run. Writes lr-mut/, lr-mut.log, lr-mut-wrap.log, lr-mut.rc, images-after-mut.txt.
set -u
L=/home/builder/logs/rgap1
W=/home/builder/wt/rgap1
NAME=lr-mut
MUTANT=catalog/head-names-unwritten-part
OUT="$L/$NAME"
export HOME=/root PATH=/root/.local/bin:/root/.cargo/bin:/usr/local/bin:/usr/bin:/bin
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0=$W
exec > "$L/$NAME-wrap.log" 2>&1
case "$OUT" in
    /home/builder/logs/rgap1/lr-mut) ;;
    *) echo "refused: OUT is '$OUT'"; echo 98 > "$L/$NAME.rc"; exit 1 ;;
esac
[ -n "$MUTANT" ] || { echo "refused: empty MUTANT"; echo 97 > "$L/$NAME.rc"; exit 1; }
cd "$W" || { echo 99 > "$L/$NAME.rc"; exit 1; }
echo "HEAD $(git rev-parse HEAD) dirty=$(git status --porcelain --untracked-files=no | wc -l)"
imgs() {
    for t in server:catalog-maintenance driver:catalog-maintenance server:catalog-maintenance-mutants driver:catalog-maintenance-mutants; do
        echo "IMAGE ravel-antithesis-$t $(docker image inspect -f '{{.Id}} {{index .Config.Labels "org.ravel.antithesis.ref"}}' ravel-antithesis-$t)"
    done
}
imgs > "$L/images-before-mut.txt"; cat "$L/images-before-mut.txt"
rm -rf "$OUT"
echo "=== $NAME start $(date -u +%FT%TZ) mutant=$MUTANT out=$OUT"
export MUTANT OUT
flock /root/.gcp-docker.lock bash -c '
    if docker ps --filter status=running --format "{{.Names}}" | grep -q ravel-antithesis; then
        echo "refused: a ravel-antithesis stack is running"; docker ps --format "{{.Names}}"; exit 3
    fi
    RAVEL_ANTITHESIS_MUTANT="$MUTANT" antithesis/catalog-maintenance/scripts/local-run.sh "$OUT" > "$OUT.log" 2>&1
    rc=$?
    echo "local-run rc=$rc"
    COMPOSE_PROJECT_NAME=ravel-antithesis-catalog docker compose -f antithesis/catalog-maintenance/config/docker-compose.yaml down --remove-orphans > /dev/null 2>&1
    echo "down rc=$?"
    exit $rc'
rc=$?
echo "=== $NAME end $(date -u +%FT%TZ) rc=$rc"
docker ps -a --filter label=com.docker.compose.project=ravel-antithesis-catalog --format "{{.Names}} {{.Status}}"
imgs > "$L/images-after-mut.txt"; cat "$L/images-after-mut.txt"
echo $rc > "$L/$NAME.rc"
echo LR-DONE
