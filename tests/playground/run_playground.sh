#!/usr/bin/env bash
# One command for the whole playground:
#   1. starts the main stack and the playground Oracle (CDC enabled, SHOP.ORDERS created)
#   2. sends every API call with curl and prints the request and the response
#   3. streams random changes into Oracle and checks that ClickHouse matches
# Re-runnable: an existing source/pipeline with the same name is reused.
#   tests/playground/run_playground.sh            CHANGES=500 tests/playground/run_playground.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

CHANGES=${CHANGES:-200}
SOURCE_NAME=playground_oracle
PIPELINE_NAME=playground_orders
PLAYGROUND=(docker compose -f tests/playground/docker-compose.yml)

step() { printf '\n\033[1;34m== %s\033[0m\n' "$*"; }
fail() { printf '\033[1;31m%s\033[0m\n' "$*" >&2; exit 1; }

# wait_until <description> <seconds> <command...>: bounded polling
wait_until() {
  local what=$1 timeout=$2; shift 2
  local deadline=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    [ $SECONDS -ge $deadline ] && fail "Timed out waiting for: $what"
    sleep 3
  done
  echo "ok: $what"
}

# call <METHOD> <path> [json body]: prints the curl command and the response; the body is left in $RESPONSE
call() {
  local method=$1 path=$2 body=${3:-}
  printf '\033[0;32m$ curl -X %s %s%s\033[0m\n' "$method" "$API$path" "${body:+ -d '$(echo "$body" | tr -s ' \n' ' ')'}"
  local raw
  raw=$(curl -s -w '\n%{http_code}' -X "$method" "${H[@]}" "$API$path" ${body:+-d "$body"})
  RESPONSE=${raw%$'\n'*}
  echo "HTTP ${raw##*$'\n'}"
  echo "$RESPONSE" | python3 -c '
import json, sys
text = sys.stdin.read()
try:
    lines = json.dumps(json.loads(text), indent=2, default=str).splitlines()
except ValueError:
    lines = text.splitlines()
print("\n".join(lines[:60]) + (f"\n  ... ({len(lines) - 60} more lines)" if len(lines) > 60 else ""))'
}

field() { echo "$RESPONSE" | python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

step "Preparing .env"
if [ ! -f .env ]; then
  sed -e "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$(openssl rand -hex 16)/" \
      -e "s/^CLICKHOUSE_PASSWORD=.*/CLICKHOUSE_PASSWORD=$(openssl rand -hex 16)/" \
      -e "s/^API_KEY=.*/API_KEY=$(openssl rand -hex 24)/" \
      -e "s/^ENCRYPTION_KEY=.*/ENCRYPTION_KEY=$(openssl rand -base64 32 | tr '+/' '-_')/" .env.example > .env
  echo "created .env with random secrets"
else
  echo "using existing .env"
fi
set -a; . ./.env; set +a
API="http://localhost:${API_HOST_PORT:-8000}/api/v1"
H=(-H "X-API-Key: ${API_KEY}" -H "Content-Type: application/json")
CH=(docker compose exec -T clickhouse clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD")

step "Starting the main stack (Kafka, Kafka Connect/Debezium, ClickHouse, PostgreSQL, API, consumer, Kafka UI)"
mkdir -p logs
docker compose --progress quiet up -d --build
wait_until "API ready" 300 curl -fs "http://localhost:${API_HOST_PORT:-8000}/ready"

step "Starting the playground Oracle (first start creates the database and enables CDC: several minutes)"
"${PLAYGROUND[@]}" --progress quiet up -d
# The init (CDC + SHOP.ORDERS) runs only on the first start; its last step creates the table.
oracle_initialised() {
  "${PLAYGROUND[@]}" exec -T playground-oracle healthcheck.sh >/dev/null 2>&1 || return 1
  printf 'SET HEADING OFF FEEDBACK OFF\nALTER SESSION SET CONTAINER = PLAYPDB;\nSELECT COUNT(*) FROM DBA_TABLES WHERE OWNER = '"'SHOP'"' AND TABLE_NAME = '"'ORDERS'"';\n' \
    | "${PLAYGROUND[@]}" exec -T playground-oracle sqlplus -s / as sysdba | grep -qw 1
}
wait_until "playground Oracle initialised" 1200 oracle_initialised

step "Checking that CDC is enabled in Oracle (ARCHIVELOG + supplemental logging)"
"${PLAYGROUND[@]}" exec -T playground-oracle sqlplus -s / as sysdba <<'SQL'
SET HEADING ON PAGESIZE 20
SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE;
SELECT USERNAME, COMMON FROM CDB_USERS WHERE USERNAME = 'C##DBZUSER' AND CON_ID = 1;
SQL

step "1. Register the Oracle database (or reuse it)"
call GET /sources
SID=$(field "next((s['id'] for s in d if s['name'] == '$SOURCE_NAME'), '')")
if [ -z "$SID" ]; then
  call POST /sources '{"name": "'$SOURCE_NAME'", "db_name": "PLAYPDB", "host": "playground-oracle", "port": 1521,
    "username": "c##dbzuser", "password": "DbzCdc_2026"}'
  SID=$(field "d['id']")
else
  echo "reusing source $SOURCE_NAME ($SID)"
fi

step "2. Test connectivity and CDC prerequisites"
call POST "/sources/$SID/test"
[ "$(field "d['status']")" = ready ] || fail "source is not ready; see the checks above"

step "3. Browse schemas, tables and columns"
call GET "/sources/$SID/schemas"
call GET "/sources/$SID/tables?schema=SHOP"
call GET "/sources/$SID/tables/SHOP/ORDERS/columns"

PIPELINE='{"name": "'$PIPELINE_NAME'", "source_id": "'$SID'", "prefix": "shop", "include_tables": ["SHOP.ORDERS"]}'
step "4. Preview the pipeline (creates nothing)"
call POST /pipelines/preview "$PIPELINE"
VIEW=$(field "d['tables'][0]['target_view']")

step "5. Create the pipeline (or reuse it) and start it"
call GET "/pipelines?source_id=$SID"
PID=$(field "next((p['id'] for p in d['items'] if p['name'] == '$PIPELINE_NAME'), '')")
if [ -z "$PID" ]; then
  call POST /pipelines "$PIPELINE"
  PID=$(field "d['id']")
else
  echo "reusing pipeline $PIPELINE_NAME ($PID)"
fi
call POST "/pipelines/$PID/start"

step "6. Wait for the connector and the initial snapshot"
pipeline_ready() {
  curl -s "${H[@]}" "$API/pipelines/$PID/status" \
    | python3 -c "import json,sys; d=json.load(sys.stdin); sys.exit(0 if d['status'] == 'RUNNING' and d['snapshot_status'] == 'completed' else 1)"
}
wait_until "pipeline RUNNING with snapshot completed" 300 pipeline_ready
call GET "/pipelines/$PID/status"
wait_until "snapshot rows in $VIEW" 120 sh -c "[ \"\$(${CH[*]} -q 'SELECT count() FROM $VIEW')\" -ge 2 ]"
"${CH[@]}" -q "SELECT * FROM $VIEW ORDER BY ORDER_ID LIMIT 10 FORMAT PrettyCompact"

step "7. Send $CHANGES random inserts/updates/deletes to Oracle"
OUTPUT=$(docker compose run --rm --no-deps -T -v "$PWD/tests/playground:/play:ro" api \
  python /play/send_data.py --host playground-oracle --service PLAYPDB --count "$CHANGES" --rate 50)
echo "$OUTPUT"
ORACLE_ROWS=$(echo "$OUTPUT" | sed -n 's/.* has \([0-9]*\) rows.*/\1/p')
ORACLE_SUM=$(echo "$OUTPUT" | sed -n 's/.*SUM(AMOUNT) = \(.*\)$/\1/p')

step "8. Compare Oracle with ClickHouse"
clickhouse_matches() {
  [ "$("${CH[@]}" -q "SELECT concat(toString(count()), ' ', toString(sum(AMOUNT))) FROM $VIEW")" = "$ORACLE_ROWS $ORACLE_SUM" ]
}
wait_until "ClickHouse matches Oracle" 180 clickhouse_matches
printf '%-12s rows=%-6s sum(amount)=%s\n' Oracle "$ORACLE_ROWS" "$ORACLE_SUM"
printf '%-12s %s\n' ClickHouse "$("${CH[@]}" -q "SELECT concat('rows=', toString(count()), '  sum(amount)=', toString(sum(AMOUNT))) FROM $VIEW")"
"${CH[@]}" -q "SELECT * FROM $VIEW ORDER BY ORDER_ID DESC LIMIT 5 FORMAT PrettyCompact"

step "9. Metrics, tables, errors and dashboard"
call GET "/pipelines/$PID/metrics"
call GET "/pipelines/$PID/tables"
call GET "/pipelines/$PID/errors"
call GET "/dashboard/overview?source_id=$SID"

step "Done"
cat <<EOF
Swagger UI:        http://localhost:${API_HOST_PORT:-8000}/docs
Kafka UI:          http://localhost:${KAFKA_UI_HOST_PORT:-8080}
ClickHouse view:   $VIEW
Playground Oracle: localhost:${PLAYGROUND_ORACLE_PORT:-1522}/PLAYPDB  (SHOP / ShopDemo_2026)
More data:         CHANGES=500 tests/playground/run_playground.sh   (re-uses source and pipeline)
Stop playground:   docker compose -f tests/playground/docker-compose.yml down -v
EOF
