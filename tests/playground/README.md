# Playground: an Oracle database, a table, a data generator and a pipeline

Hands-on walkthrough: a dedicated Oracle database with CDC enabled and a `SHOP.ORDERS` table, a data
generator, and every `curl` call needed to replicate the table into ClickHouse.

| File | Purpose |
|---|---|
| `docker-compose.yml` | playground Oracle Free (PDB `PLAYPDB`, host port 1522). On first start it enables CDC (ARCHIVELOG, supplemental logging, `C##DBZUSER`) and creates `SHOP.ORDERS`. Joins the main stack's network as `playground-oracle` |
| `run_playground.sh` | **does everything**: starts the main stack and the playground Oracle, runs every API call with `curl` (printing request and response), sends random changes and checks that ClickHouse matches Oracle |
| `oracle/shop.sql` | schema `SHOP` + table `SHOP.ORDERS` with 2 seed rows (idempotent) |
| `oracle/demo_init.sh`, `oracle/setup_logminer.sql`, `oracle/create_cdc_user.sql` | first-start CDC setup used by both the playground and the demo Oracle; the two SQL scripts are also what a DBA runs on a real database |
| `oracle/sample_data.sql` | HR/SALES sample schemas for the demo Oracle (`tests/demo/docker-compose.yml`) |
| `send_data.py` | random inserts (60%), updates (30%) and deletes (10%), then prints Oracle's row count and amount total |
| `setup_oracle.sh` | alternative: creates the same table in the demo Oracle (`tests/demo`, `oracle` / `ORCLPDB1`) |

All commands run from the repository root.

## Quick way: one command

```bash
tests/playground/run_playground.sh             # first run: ~5 min (Oracle creates its database)
CHANGES=1000 tests/playground/run_playground.sh # re-run with more data; source and pipeline are reused
docker compose -f tests/playground/docker-compose.yml down -v   # remove the playground Oracle
```

The sections below explain each step the script performs, so you can also do it by hand.

## 1. Start the stack and the playground Oracle

```bash
cp -n .env.example .env        # then replace the placeholders (see the main README "Quick start")
docker compose up -d --build                                   # main stack first (it owns the network)
docker compose -f tests/playground/docker-compose.yml up -d
docker compose -f tests/playground/docker-compose.yml logs -f  # wait for "CDC demo initialisation complete"
```

`playground-oracle` is Oracle Free 26ai with a CDB (`FREE`) and the pluggable database `PLAYPDB`.

## 2. Enable CDC in Oracle

Debezium LogMiner needs four things. The playground container does all of them on first start
(`oracle/demo_init.sh` with `DEMO_PDB=PLAYPDB`). For a real database, a DBA runs the same scripts once:

| Requirement | How | Script |
|---|---|---|
| ARCHIVELOG mode | `SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;` (needs a restart) | `oracle/setup_logminer.sql` |
| Minimal supplemental logging | `ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;` | same script |
| A CDC user | common user `C##DBZUSER` with the LogMiner privileges from the Debezium docs | `oracle/create_cdc_user.sql <password>` |
| Full before-images per table | `ALTER TABLE <schema>.<table> ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;` | done for `ORDERS` by `setup_oracle.sh` |

On a real server, the simplest way is `scripts/enable_cdc.sh`: set the address, port, service name and a SYSDBA user/password at the top and run it. It enables CDC for all tables over a normal connection or port-forward; see the main README, "Connecting to Oracle and port forwarding". Or run the SQL scripts yourself as SYSDBA on the CDB root:

```bash
sqlplus / as sysdba @tests/playground/oracle/setup_logminer.sql
sqlplus / as sysdba @tests/playground/oracle/create_cdc_user.sql 'Strong_Password_1'
```

Check that CDC is enabled (expect `ARCHIVELOG` and `YES`):

```bash
docker compose -f tests/playground/docker-compose.yml exec -T playground-oracle sqlplus -s / as sysdba <<'SQL'
SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE;
SQL
```

## 3. The table

The playground Oracle creates it on first start from `oracle/shop.sql`. To create it in the main
stack's demo Oracle instead, run `tests/playground/setup_oracle.sh`.

```sql
CREATE TABLE SHOP.ORDERS (
    ORDER_ID   NUMBER(10,0) PRIMARY KEY,   -- a primary key is required for replication
    CUSTOMER   VARCHAR2(100) NOT NULL,
    AMOUNT     NUMBER(12,2),
    STATUS     VARCHAR2(20),
    CREATED_AT TIMESTAMP(6));
ALTER TABLE SHOP.ORDERS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
```

Run later DDL on this table as `SHOP` (`ShopDemo_2026`), not as SYS: Debezium ignores DDL issued by SYS/SYSTEM.
To connect from your machine, use `localhost:1522/PLAYPDB`.

## 4. Register the database and create the pipeline with curl

Set up the shell once (reads `API_KEY` and `API_HOST_PORT` from `.env`):

```bash
set -a; . ./.env; set +a
API="http://localhost:${API_HOST_PORT:-8000}/api/v1"
H=(-H "X-API-Key: $API_KEY" -H "Content-Type: application/json")
```

**Register the Oracle database.**
- `host` is `playground-oracle` because the API reaches the database over the Compose network. For your own server, use its hostname or IP.
- `db_name` is the PDB service name.
- `name` is your label and becomes part of the pipeline namespace.

```bash
curl -s "${H[@]}" -X POST "$API/sources" -d '{
  "name": "playground_oracle", "db_name": "PLAYPDB", "host": "playground-oracle", "port": 1521,
  "username": "c##dbzuser", "password": "DbzCdc_2026"}'
# -> {"id": "…", "status": "ready", "connection_mode": "pdb", "password": "********", …}
SID=<id from the response>
```

**Test it.** Every check should be `ok`; any failing check comes with the fix:

```bash
curl -s "${H[@]}" -X POST "$API/sources/$SID/test"
```

**Browse what can be replicated:**

```bash
curl -s "${H[@]}" "$API/sources/$SID/schemas"                          # SHOP appears; SYS & co. never do
curl -s "${H[@]}" "$API/sources/$SID/tables?schema=SHOP"
curl -s "${H[@]}" "$API/sources/$SID/tables/SHOP/ORDERS/columns"       # recommended ClickHouse types
```

**Preview the pipeline.** Nothing is created. Expect `"valid": true` and these names:
- namespace `shop_playground_oracle_playpdb`;
- topic `shop_playground_oracle_playpdb.SHOP.ORDERS`;
- view `replication.shop_playground_oracle_playpdb__SHOP__ORDERS`.

```bash
curl -s "${H[@]}" -X POST "$API/pipelines/preview" -d '{
  "name": "shop_orders", "source_id": "'$SID'", "prefix": "shop", "include_tables": ["SHOP.ORDERS"]}'
```

**Create and start it:**

```bash
curl -s "${H[@]}" -X POST "$API/pipelines" -d '{
  "name": "shop_orders", "source_id": "'$SID'", "prefix": "shop", "include_tables": ["SHOP.ORDERS"]}'
PID=<id from the response>
curl -s "${H[@]}" -X POST "$API/pipelines/$PID/start"     # 202: tables, topics and the connector are created in the background
curl -s "${H[@]}" "$API/pipelines/$PID/status"            # wait for "status": "RUNNING", "snapshot_status": "completed"
```

Optional custom mapping. This creates a separate pipeline, so it needs its own prefix and therefore its own namespace:
- the destination table is renamed to `orders_clean`;
- `CUSTOMER` is renamed to `customer_name`;
- `AMOUNT` gets a wider type;
- `STATUS` is not replicated.

```bash
curl -s "${H[@]}" -X POST "$API/pipelines" -d '{
  "name": "shop_orders_clean", "source_id": "'$SID'", "prefix": "shopclean", "include_tables": ["SHOP.ORDERS"],
  "table_mappings": [{"source_schema": "SHOP", "source_table": "ORDERS", "target_table_name": "orders_clean",
    "columns": [
      {"source_name": "ORDER_ID", "target_name": "order_id"},
      {"source_name": "CUSTOMER", "target_name": "customer_name"},
      {"source_name": "AMOUNT", "target_name": "amount", "target_type": "Nullable(Decimal(18,2))"},
      {"source_name": "STATUS", "selected": false}]}]}'
```

## 5. Send data and watch it replicate

Run it inside the app image, which already has `oracledb`, on the Compose network:

```bash
docker compose run --rm --no-deps -v "$PWD/tests/playground:/play:ro" api \
  python /play/send_data.py --host playground-oracle --service PLAYPDB --count 300 --rate 20
# or from the host (pip install oracledb): python tests/playground/send_data.py --port 1522 --service PLAYPDB
# ... done: {'insert': 172, 'update': 95, 'delete': 33}
# Oracle SHOP.ORDERS now has 141 rows, SUM(AMOUNT) = 37570.06
```

Compare with ClickHouse (allow a few seconds for the last changes):

```bash
docker compose exec -T clickhouse clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
  -q "SELECT count(), sum(AMOUNT) FROM replication.shop_playground_oracle_playpdb__SHOP__ORDERS"
# 141   37570.06
```

To watch it while it runs:
- Pipeline metrics and errors:
  - `curl -s "${H[@]}" "$API/pipelines/$PID/metrics"`
  - `curl -s "${H[@]}" "$API/pipelines/$PID/errors"`
- The whole dashboard: `curl -s "${H[@]}" "$API/dashboard/overview"`
- Kafka UI at `http://localhost:${KAFKA_UI_HOST_PORT:-8080}`, under Topics → `shop_playground_oracle_playpdb.SHOP.ORDERS` → Messages, and the `clickhouse-replication` consumer group for lag.
- The consumer log: `tail -f logs/consumer-*.log`

## 6. Try a schema change

```bash
docker compose -f tests/playground/docker-compose.yml exec -T playground-oracle \
  sqlplus -s SHOP/ShopDemo_2026@//localhost:1521/PLAYPDB <<'SQL'
ALTER TABLE ORDERS ADD NOTE VARCHAR2(200);
UPDATE ORDERS SET NOTE = 'gift' WHERE ROWNUM = 1;
COMMIT;
SQL
```

The new `NOTE` column appears in the ClickHouse view within seconds, and `GET $API/pipelines/$PID/tables` shows `schema_version: 2`. The custom-mapping pipeline lists explicit columns, so it does not pick up `NOTE` automatically.

## 7. Pause, resume, clean up

```bash
curl -s "${H[@]}" -X POST "$API/pipelines/$PID/pause"    # changes wait in Oracle redo / Kafka
curl -s "${H[@]}" -X POST "$API/pipelines/$PID/resume"
curl -s "${H[@]}" -X DELETE "$API/pipelines/$PID"        # stops capture; topics, tables and the namespace are kept
docker compose -f tests/playground/docker-compose.yml down -v   # remove the playground Oracle and its data
scripts/clean_up.sh                                             # remove EVERYTHING (stack + all test Oracles + data)
```
