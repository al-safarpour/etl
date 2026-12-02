#!/usr/bin/env bash
# End-to-end demonstration: starts the stack and the demo Oracle (tests/demo/docker-compose.yml),
# then registers the database, creates pipelines and replicates inserts, updates, deletes and a schema change.
#   scripts/demo.sh             run the demo (expects a demo database that has not been used yet)
#   scripts/demo.sh --fresh     first delete the stack's and the demo Oracle's data, then run the demo
# Requires: docker compose v2.20.3+, curl, python3, openssl.
set -euo pipefail
cd "$(dirname "$0")/.."
DEMO_ORACLE=(docker compose -f tests/demo/docker-compose.yml)

say() { printf '\n\033[1;34m== %s\033[0m\n' "$*"; }
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

if [ ! -f .env ]; then
  say "Creating .env with random secrets"
  sed -e "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$(openssl rand -hex 16)/" \
      -e "s/^CLICKHOUSE_PASSWORD=.*/CLICKHOUSE_PASSWORD=$(openssl rand -hex 16)/" \
      -e "s/^CLICKHOUSE_READONLY_PASSWORD=.*/CLICKHOUSE_READONLY_PASSWORD=$(openssl rand -hex 16)/" \
      -e "s/^MCP_JWT_SECRET=.*/MCP_JWT_SECRET=$(openssl rand -hex 32)/" \
      -e "s/^API_KEY=.*/API_KEY=$(openssl rand -hex 24)/" \
      -e "s/^ENCRYPTION_KEY=.*/ENCRYPTION_KEY=$(openssl rand -base64 32 | tr '+/' '-_')/" .env.example > .env
fi
set -a; . ./.env; set +a
API="http://localhost:${API_HOST_PORT:-8000}"
AUTH=(-H "X-API-Key: ${API_KEY}" -H "Content-Type: application/json")
CH=(docker compose exec -T clickhouse clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD")
oracle_hr() { "${DEMO_ORACLE[@]}" exec -T oracle sqlplus -s HR/HrDemo_2026@//localhost:1521/ORCLPDB1; }

# wait_until <description> <seconds> <command...>: bounded polling, never assume replication is immediate
wait_until() {
  local what=$1 timeout=$2; shift 2
  local deadline=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    if [ $SECONDS -ge $deadline ]; then echo "Timed out waiting for: $what" >&2; exit 1; fi
    sleep 3
  done
  echo "ok: $what"
}

if [ "${1:-}" = "--fresh" ]; then
  say "Removing the demo Oracle and the stack, including their data"
  "${DEMO_ORACLE[@]}" down -v
  docker compose down -v
fi

say "Starting the stack (Kafka, Kafka UI, ClickHouse, Kafka Connect, PostgreSQL, migrations, API, consumer)"
mkdir -p logs
docker compose --progress quiet up -d --build
wait_until "API ready" 300 curl -fs "$API/ready"

say "Starting the demo Oracle (first start creates the database and enables CDC: a few minutes)"
"${DEMO_ORACLE[@]}" --progress quiet up -d
# The init (CDC + sample schemas) runs only on the first start; its last step creates the sample tables.
oracle_initialised() {
  "${DEMO_ORACLE[@]}" exec -T oracle healthcheck.sh >/dev/null 2>&1 || return 1
  printf 'SET HEADING OFF FEEDBACK OFF\nALTER SESSION SET CONTAINER = ORCLPDB1;\nSELECT COUNT(*) FROM DBA_TABLES WHERE OWNER = '"'SALES'"' AND TABLE_NAME = '"'ORDER_ITEMS'"';\n' \
    | "${DEMO_ORACLE[@]}" exec -T oracle sqlplus -s / as sysdba | grep -qw 1
}
wait_until "demo Oracle initialised" 900 oracle_initialised

say "Registering the Oracle source (name=customer_oracle, db_name=ORCLPDB1)"
SOURCE=$(curl -s "${AUTH[@]}" -X POST "$API/api/v1/sources" -d '{
  "name": "customer_oracle", "db_name": "ORCLPDB1", "host": "oracle", "port": 1521,
  "username": "c##dbzuser", "password": "DbzCdc_2026"}')
SID=$(echo "$SOURCE" | json "d.get('id') or sys.exit('source registration failed (already registered? run scripts/demo.sh --fresh): ' + str(d))")
echo "$SOURCE" | json "{k: d[k] for k in ('id', 'name', 'db_name', 'status', 'connection_mode', 'password')}"

say "Browsing eligible schemas, tables and columns (native Oracle schemas are never listed)"
curl -s "${AUTH[@]}" "$API/api/v1/sources/$SID/schemas" | json "d['items']"
curl -s "${AUTH[@]}" "$API/api/v1/sources/$SID/tables?schema=HR" | json "[(t['name'], t['replication_supported'], t['reason']) for t in d['items']]"
curl -s "${AUTH[@]}" "$API/api/v1/sources/$SID/tables/HR/EMPLOYEES/columns" | \
  json "'\n'.join(f\"{c['source_name']:<12}{c['oracle_type']:<16}{c['recommended_target_type']:<28}{c['allowed_target_types']}\" for c in d['columns'])"

PIPELINE='{"name": "employees", "source_id": "'$SID'", "prefix": "analytics", "include_tables": ["HR.EMPLOYEES"]}'
say "Previewing the pipeline (nothing is created)"
curl -s "${AUTH[@]}" -X POST "$API/api/v1/pipelines/preview" -d "$PIPELINE" | \
  json "{'valid': d['valid'], 'namespace': d['namespace'], 'connector': d['connector_name'], 'topics': [t['topic'] for t in d['tables']], 'view': [t['target_view'] for t in d['tables']], 'table': [t['target_table'] for t in d['tables']]}"

say "Creating and starting the pipeline"
PID=$(curl -s "${AUTH[@]}" -X POST "$API/api/v1/pipelines" -d "$PIPELINE" | json "d['id']")
curl -s "${AUTH[@]}" -X POST "$API/api/v1/pipelines/$PID/start" | json "{'status': d['status'], 'desired': d['desired_status']}"
VIEW=replication.analytics_customer_oracle_orclpdb1__HR__EMPLOYEES
wait_until "initial snapshot in $VIEW" 300 sh -c "[ \"\$(${CH[*]} -q 'SELECT count() FROM $VIEW')\" = 2 ]"
"${CH[@]}" -q "SELECT ID, NAME, SALARY FROM $VIEW ORDER BY ID FORMAT PrettyCompact"

say "Insert, update and delete in Oracle"
oracle_hr <<'SQL'
INSERT INTO EMPLOYEES VALUES (3, 'Charlie', 7000, SYSTIMESTAMP);
UPDATE EMPLOYEES SET SALARY = 8000 WHERE ID = 1;
DELETE FROM EMPLOYEES WHERE ID = 2;
COMMIT;
SQL
wait_until "CDC changes applied" 180 sh -c "[ \"\$(${CH[*]} -q 'SELECT groupArray((ID, NAME, toInt64(SALARY))) FROM (SELECT * FROM $VIEW ORDER BY ID)')\" = \"[(1,'Alice',8000),(3,'Charlie',7000)]\" ]"
"${CH[@]}" -q "SELECT ID, NAME, SALARY FROM $VIEW ORDER BY ID FORMAT PrettyCompact"
echo "Physical table (versions and delete markers; the view deduplicates with FINAL):"
"${CH[@]}" -q "SELECT _cdc_key_1, ID, NAME, SALARY, _cdc_version, _cdc_deleted FROM ${VIEW}__cdc ORDER BY _cdc_version FORMAT PrettyCompact"

say "Schema evolution: ALTER TABLE EMPLOYEES ADD EMAIL VARCHAR2(200)"
oracle_hr <<'SQL'
ALTER TABLE EMPLOYEES ADD EMAIL VARCHAR2(200);
UPDATE EMPLOYEES SET EMAIL = 'alice@example.com' WHERE ID = 1;
COMMIT;
SQL
wait_until "EMAIL column replicated" 180 sh -c "${CH[*]} -q \"SELECT EMAIL FROM $VIEW WHERE ID = 1\" | grep -q alice@example.com"
"${CH[@]}" -q "SELECT * FROM $VIEW ORDER BY ID FORMAT PrettyCompact"

say "Second pipeline: custom table/column names, deselected primary key, type override"
CUSTOM='{"name": "employee_analytics", "source_id": "'$SID'", "prefix": "analytics_hr", "include_tables": ["HR.EMPLOYEES"],
  "table_mappings": [{"source_schema": "HR", "source_table": "EMPLOYEES", "target_table_name": "staff", "columns": [
    {"source_name": "ID", "selected": false},
    {"source_name": "NAME", "selected": true, "target_name": "first_name", "target_type": "Nullable(String)"},
    {"source_name": "SALARY", "selected": true, "target_name": "salary_amount", "target_type": "Nullable(Decimal(18,2))"}]}]}'
PID2=$(curl -s "${AUTH[@]}" -X POST "$API/api/v1/pipelines" -d "$CUSTOM" | json "d['id']")
curl -s "${AUTH[@]}" -X POST "$API/api/v1/pipelines/$PID2/start" > /dev/null
STAFF=replication.analytics_hr_customer_oracle_orclpdb1__HR__staff
wait_until "custom view $STAFF" 300 sh -c "[ \"\$(${CH[*]} -q 'SELECT count() FROM $STAFF')\" = 2 ]"
"${CH[@]}" -q "SELECT * FROM $STAFF ORDER BY first_name FORMAT PrettyCompact"
"${CH[@]}" -q "SHOW CREATE TABLE ${STAFF}__cdc" | sed 's/\\n/\n/g'

say "Duplicate prefix for the same source is rejected with HTTP 409"
curl -s -o /dev/null -w "HTTP %{http_code}\n" "${AUTH[@]}" -X POST "$API/api/v1/pipelines" \
  -d '{"name": "duplicate", "source_id": "'$SID'", "prefix": "analytics"}'

say "Pipeline status, metrics and dashboard"
curl -s "${AUTH[@]}" "$API/api/v1/pipelines/$PID/status" | json "{k: d[k] for k in ('status', 'snapshot_status', 'replication_status', 'connector')}"
curl -s "${AUTH[@]}" "$API/api/v1/pipelines/$PID/metrics" | json "{k: d[k] for k in ('events_applied', 'consumer_lag_events', 'last_insert_at', 'throughput_events_per_second', 'units')}"
curl -s "${AUTH[@]}" "$API/api/v1/dashboard/overview" | json "[(s['name'], s['password'], [(p['name'], p['status'], p['replication_status']) for p in s['pipelines']]) for s in d['items']]"

say "Inspecting infrastructure"
echo "Connectors:"; docker compose exec -T debezium curl -s localhost:8083/connectors; echo
echo "Connector status:"; docker compose exec -T debezium curl -s localhost:8083/connectors/oracle-analytics_customer_oracle_orclpdb1/status; echo
echo "Kafka topics:"; docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep analytics
echo "Consumer group lag:"; docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$KAFKA_CONSUMER_GROUP" 2>/dev/null | awk '{print $2, $4, $5, $6}' | column -t
echo "PostgreSQL metadata:"; docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT p.namespace, t.source_schema, t.source_table, t.target_view, t.status, t.schema_version FROM table_mappings t JOIN pipelines p ON p.id = t.pipeline_id ORDER BY 1, 3"
echo "ClickHouse objects:"; "${CH[@]}" -q "SELECT name, engine FROM system.tables WHERE database = 'replication' ORDER BY name FORMAT PrettyCompact"
echo "Application log files:"; ls -l logs/
echo
echo "Kafka UI:    http://localhost:${KAFKA_UI_HOST_PORT:-8080}"
echo "Swagger UI:  $API/docs"
say "Demo complete"
