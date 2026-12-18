#!/bin/bash
set -euo pipefail
umask 077
cd /opt/tro-case-watch-live
base=739d7d3098882ba338c3ac9fbad86cf8516606b3
target=c42092779f558cfe09c3cad75c8318846c06cf31
db=/var/lib/tro-case-watch/data/tro-watch.sqlite
compose=(docker compose -f deploy/oci/compose.yml)
report() {
  python3 - "$db" <<'PY'
import sqlite3,sys
d=sqlite3.connect("file:"+sys.argv[1]+"?mode=ro", uri=True)
for query in [
    "select primary_source,count(*),max(created_at) from docket_entries where created_at>=strftime('%Y-%m-%dT%H:%M:%S','now','-24 hours') group by primary_source",
    "select mode,status,count(*),max(started_at) from sync_runs where started_at>=strftime('%Y-%m-%dT%H:%M:%S','now','-1 hour') group by mode,status",
    "select checkpoint_key,json_extract(value_json,'$.code'),json_extract(value_json,'$.nextAttemptAt') from checkpoints where checkpoint_key like 'system:enrichment-provider:%'",
    "select 'pending/leased',json_array_length(value_json,'$.pending'),json_array_length(value_json,'$.leased') from checkpoints where checkpoint_key='system:webhook-enrichment-queue'",
    "select status,count(*),max(received_at) from courtlistener_webhook_events group by status"
]:
    for row in d.execute(query): print(*row)
PY
}
if [[ ${1:-} == report ]]; then report; exit; fi
[[ $(git rev-parse HEAD) == "$base" && -z $(git status --porcelain) ]]
[[ -s $db ]]
git cat-file -e "$target^{commit}"
docker exec oci-worker-1 node -e '
const e=process.env;
if(!/^(true|1|yes)$/i.test(e.SIGNAL_FEED_ENABLED||"") || !e.SIGNAL_FEED_PUBLIC_CASES_URL) throw Error("Public discovery is not configured");
console.log("Discovery mode:",e.SIGNAL_FEED_API_KEY ? "API (public discovery not used)" : "public");
'
backup=$(mktemp -d /var/lib/tro-case-watch/recovery/trohub-c420927.XXXXXXXX)
echo "$backup"
git archive -o "$backup/code.tar" HEAD
install -m 600 .env "$backup/env"
old=$(docker inspect -f '{{.Image}}' oci-app-1)
[[ $old == "$(docker inspect -f '{{.Image}}' oci-worker-1)" ]]
docker tag "$old" tro-case-watch:rollback-739d7d3
echo "Backing up SQLite"
python3 - "$db" "$backup/db.sqlite" <<'PY'
import sqlite3,sys
src=sqlite3.connect("file:"+sys.argv[1]+"?mode=ro",uri=True)
dst=sqlite3.connect(sys.argv[2])
src.backup(dst,pages=512)
assert dst.execute("select count(*) from cases").fetchone()[0]>0
dst.close()
PY
echo "Building candidate"
mkdir "$backup/build"
git archive "$target" src public test scripts | tar -x -C "$backup/build"
docker build -t tro-case-watch:trohub-c420927 -f - "$backup/build" <<'EOF'
FROM tro-case-watch:rollback-739d7d3
COPY src /app/src
COPY public /app/public
EOF
docker run --rm --memory=512m --cpus=1 -v "$backup/build/test:/app/test:ro" -v "$backup/build/scripts:/app/scripts:ro" tro-case-watch:trohub-c420927 node --test --test-concurrency=1 > "$backup/tests.log" 2>&1 || {
  grep -E '^not ok|^# fail' "$backup/tests.log" | head
  exit 1
}
tail -8 "$backup/tests.log"
git merge --ff-only "$target"
start() {
  "${compose[@]}" up --no-build --no-deps -d --wait --wait-timeout 120 app worker
}
docker tag tro-case-watch:trohub-c420927 tro-case-watch:production
if ! start || ! curl -fsS --retry 3 --max-time 10 --resolve www.trotracker.com:443:127.0.0.1 https://www.trotracker.com/ | grep -F 'app.js?v=20261218' >/dev/null; then
  docker tag "$old" tro-case-watch:production
  start
  echo "Rolled back runtime. Git checkout is $target"
  exit 1
fi
for name in oci-worker-1 oci-app-1; do
  [[ $(docker inspect -f '{{.Image}}' "$name") == "$(docker image inspect -f '{{.Id}}' tro-case-watch:trohub-c420927)" ]]
done
echo "Released $target"
report
