# ETL Pipeline Manager

Oracle → ClickHouse CDC replication platform.


Register Oracle databases through a REST API, browse their application schemas, choose tables and
columns (with optional renames and type overrides), and replicate them continuously into **one shared
ClickHouse** instance. Debezium (LogMiner) captures the snapshot and changes, Kafka carries them, and a
scalable Python consumer writes them to ClickHouse with deduplicated, current-state views.

New databases, tables, columns and pipelines are configuration in PostgreSQL. Adding them needs no code
change, image rebuild or restart.

- [Architecture](#architecture)
- [Quick start](#quick-start)
- [Running the demo, the playground and your own Oracle](#running-the-demo-the-playground-and-your-own-oracle)
- [Docker Compose](#docker-compose)
- [Configuration](#configuration)
- [Oracle prerequisites](#oracle-prerequisites)
- [REST API and UI flow](#rest-api-and-ui-flow)
- [Naming, namespaces and ownership](#naming-namespaces-and-ownership)
- [Type mapping and destination tables](#type-mapping-and-destination-tables)
- [Consistency model](#consistency-model)
- [Schema evolution](#schema-evolution)
- [Pipeline lifecycle](#pipeline-lifecycle)
- [Monitoring and logs](#monitoring-and-logs)
- [Security](#security)
- [Testing](#testing)
- [Troubleshooting](#troubleshooting)
- [Known limitations](#known-limitations)

## Architecture

```mermaid
flowchart LR
    UI[Future UI / API client] --> API[FastAPI control plane<br/>+ reconcile loop]
    API --> PG[(PostgreSQL<br/>metadata, Alembic)]
    API -->|dictionary queries| ORA[(Oracle A / B / C)]
    API -->|REST| KC[Kafka Connect cluster<br/>Debezium Oracle, LogMiner]
    API -->|DDL, catalog checks| CH[(ClickHouse<br/>single shared instance)]
    KC -->|LogMiner| ORA
    KC --> K[(Kafka, KRaft)]
    K --> C[Python consumer group<br/>N replicas]
    C -->|batched inserts| CH
    C --> PG
    K --- UIK[Kafbat Kafka UI]
```

| Component | Role |
|---|---|
| **API** (`app/main.py`) | Sources, discovery, mapping recommendations, preview, pipelines, dashboard, health. Its background reconcile loop converges each pipeline's ClickHouse tables, Kafka topics and Debezium connector to the desired state. A per-pipeline PostgreSQL advisory lock keeps two API replicas from reconciling the same pipeline. |
| **Consumer** (`app/consumer/main.py`) | One consumer group for all pipelines. Decodes Debezium events, maps them with the persisted projection, batches inserts, applies safe schema changes and commits offsets only after successful writes. |
| **Kafka Connect + Debezium** | One connector per pipeline. Kafka Connect handles snapshots, LogMiner streaming, source offsets, task placement and recovery. |
| **PostgreSQL** | Configuration, mappings, schema versions, errors and metrics. It is not an offset store: Kafka Connect owns source offsets and the consumer group owns sink offsets. |

Debezium, Kafka and Python are kept separate on purpose:
- Debezium already solves Oracle CDC (LogMiner, snapshots, offsets).
- Kafka is the durable, replayable buffer between capture and apply.
- The Python consumer holds the ClickHouse-specific logic: projection, types, versions and DDL.

Each piece scales and fails independently.

Both the API and the consumer run from one Python image (`docker/Dockerfile`) with different commands; migrations run from the same image too.

```text
app/
  main.py               FastAPI app, error handling, reconcile loop
  config.py             Pydantic Settings (environment variables)
  database.py models.py SQLAlchemy engine/session and metadata models
  security.py           API keys, tenants, credential encryption (CLI: create-key)
  errors.py logging_config.py
  api/                  sources, pipelines, dashboard + health routers
  api/models/           Pydantic request/response models (sources, pipelines, common)
  services/             sources, pipelines (planning, lifecycle, reconcile), naming, debezium, metrics
  connectors/           oracle (connectivity, eligibility, discovery), clickhouse, kafka
  schema_management/    type_mapping (the single type engine), projection, ddl, evolution
  consumer/             main (worker loop), events, values, batch, offsets
docker/Dockerfile       the single Python image (API, consumer, migrations); build context is the repo root
docker_compose/         kafka.yml clickhouse.yml debezium.yml services.yml
docker/Dockerfile.debezium  Kafka Connect + Debezium + Oracle JDBC
migrations/             Alembic env and revisions
scripts/demo.sh         reproducible end-to-end demo
scripts/enable_cdc.sh   enable LogMiner CDC for all tables of an Oracle database (connection at the top)
scripts/clean_up.sh     reset: delete all API, Kafka, ClickHouse and Oracle data (--start brings everything back empty)
tests/unit tests/integration
tests/demo/             demo Oracle (docker-compose.yml) used by scripts/demo.sh and the integration tests
tests/oracle/           plain Oracle without CDC (docker-compose.yml) + sample APP.CUSTOMERS schema, for scripts/enable_cdc.sh
tests/playground/       playground Oracle, Oracle CDC setup scripts (oracle/*.sql), data generator, run_playground.sh
```

## Quick start

Requirements:
- Docker Engine with **Docker Compose v2.20.3+** (tested with v2.40.3);
- about 6 GB RAM for the full demo, which includes Oracle Free;
- `curl`, `python3` and `openssl` for the demo script.

```bash
cp .env.example .env
# replace every placeholder, e.g.:
sed -i "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$(openssl rand -hex 16)/; \
        s/^CLICKHOUSE_PASSWORD=.*/CLICKHOUSE_PASSWORD=$(openssl rand -hex 16)/; \
        s/^CLICKHOUSE_READONLY_PASSWORD=.*/CLICKHOUSE_READONLY_PASSWORD=$(openssl rand -hex 16)/; \
        s/^MCP_JWT_SECRET=.*/MCP_JWT_SECRET=$(openssl rand -hex 32)/; \
        s/^API_KEY=.*/API_KEY=$(openssl rand -hex 24)/; \
        s/^ENCRYPTION_KEY=.*/ENCRYPTION_KEY=$(openssl rand -base64 32 | tr '+\/' '-_')/" .env

docker compose up -d --build          # everything except the demo Oracle
open http://localhost:8000/docs       # Swagger / OpenAPI
```

All accounts come from `.env`: the ClickHouse admin and Postgres users are created by their images, and the
read-only `CLICKHOUSE_READONLY_USER` (used by the MCP server) is created/updated by the `mcp` service (as the
ClickHouse admin) every time it starts.

**MCP server (read-only ClickHouse queries)** at `http://localhost:${MCP_HOST_PORT}/mcp`, JWT-protected:

```bash
TOKEN=$(docker compose exec -T mcp python -m app.mcp_server token --sub alice --days 30)
claude mcp add --transport http clickhouse http://localhost:8020/mcp --header "Authorization: Bearer $TOKEN"
```

Rotating `MCP_JWT_SECRET` (then `docker compose up -d mcp`) revokes every token.

Full demo with a disposable Oracle Free database:

```bash
scripts/demo.sh            # creates .env if missing, starts the stack and the demo Oracle (tests/demo), runs the scenario
scripts/demo.sh --fresh    # same, after wiping the stack's and the demo Oracle's data
```

The demo does the following:
1. registers `customer_oracle` / `ORCLPDB1` and browses its schemas, tables and columns;
2. previews and starts the `analytics` pipeline;
3. waits (with bounded polling) for the initial rows;
4. applies an insert, an update and a delete;
5. adds a column;
6. creates a second pipeline with a custom mapping;
7. shows that a duplicate prefix gets **HTTP 409**;
8. prints the status, metrics, dashboard, topics, connector, PostgreSQL metadata, ClickHouse objects and `/logs`.

The final logical view is:

```text
ID | NAME    | SALARY | ... | EMAIL
1  | Alice   | 8000   |     | alice@example.com
3  | Charlie | 7000   |     |
```

## Running the demo, the playground and your own Oracle

Three Oracle databases are available for trying the platform. None of them is part of the product stack. Each has its own Compose file under `tests/` and joins the stack's network, so **start the stack first** (`docker compose up -d --build`).

| | Compose file | Container / PDB / host port | CDC enabled | Use it for |
|---|---|---|---|---|
| Demo | `tests/demo/docker-compose.yml` | `oracle` / `ORCLPDB1` / 1521 | yes, on first start | `scripts/demo.sh` and the integration tests |
| Playground | `tests/playground/docker-compose.yml` | `playground-oracle` / `PLAYPDB` / 1522 | yes, on first start | `tests/playground/run_playground.sh` and the curl walkthrough |
| Your own | `tests/oracle/docker-compose.yml` | `my-oracle` / `MYPDB` / 1523 | **no**: you enable it with `scripts/enable_cdc.sh` | practising the full setup, as on a real database |

### Demo

```bash
scripts/demo.sh            # stack + demo Oracle, then the HR.EMPLOYEES scenario (snapshot, insert/update/delete, ADD COLUMN, custom mapping, 409)
scripts/demo.sh --fresh    # the same after wiping the stack's and the demo Oracle's data
```

### Playground

```bash
tests/playground/run_playground.sh              # stack + playground Oracle, every API call printed, random changes, Oracle vs ClickHouse check
CHANGES=1000 tests/playground/run_playground.sh # run again with more data (source and pipeline are reused)
docker compose -f tests/playground/docker-compose.yml down -v   # remove the playground Oracle
```

The step-by-step version with all curl commands is in [`tests/playground/README.md`](tests/playground/README.md).

### Your own Oracle, from scratch

**1. Run Oracle.** It takes 1–2 minutes until the container is healthy. It starts with CDC off (`NOARCHIVELOG`).

```bash
docker compose -f tests/oracle/docker-compose.yml up -d
docker compose -f tests/oracle/docker-compose.yml ps                        # wait for "healthy"
```

**2. Enable CDC for all tables.** The connection at the top of `scripts/enable_cdc.sh` is already set for `my-oracle` (published on `localhost:1523`). For another database, change these values; see [Connecting to Oracle](#connecting-to-oracle-and-port-forwarding):

```bash
ORACLE_HOST="localhost"
ORACLE_PORT="1523"
ORACLE_SERVICE="MYPDB"
ORACLE_USER="sys"
ORACLE_PASSWORD="MySys_2026"
```

```bash
scripts/enable_cdc.sh
# 1. supplemental logging for ALL tables (database-wide: current and future tables)
# 2. C##DBZUSER (password DbzCdc_2026) created with the Debezium privileges
# 3. ARCHIVELOG: this new database has it off, so the script stops and prints "Please restart the database"
```

Restart the database manually as the script says, on the database server, then run the script again. It then ends with the green success message:

```bash
docker exec -i my-oracle sqlplus -s / as sysdba <<'SQL'
SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
ALTER PLUGGABLE DATABASE ALL OPEN;
ALTER PLUGGABLE DATABASE ALL SAVE STATE;
SQL
scripts/enable_cdc.sh
```

**3. Create a table with data.** Database-wide logging already covers it, so nothing else is needed:

```bash
{ echo "ALTER SESSION SET CONTAINER = MYPDB;"; cat tests/oracle/app_schema.sql; } | docker exec -i my-oracle sqlplus -s / as sysdba
```

**4. Register the database in the API and replicate the table.** Run the blocks in order in one terminal; each response is pretty-printed.

**4a. Prepare the shell.** Loads `API_KEY` and the ports from `.env`, and defines the API address, the request headers and a `pretty` helper:

```bash
set -a; . ./.env; set +a
API="http://localhost:${API_HOST_PORT:-8000}/api/v1"
H=(-H "X-API-Key: $API_KEY" -H "Content-Type: application/json")
pretty() { python3 -m json.tool; }
```

**4b. Register the Oracle database.** Stores the connection (password encrypted) and tests it right away. The response has the source `id`, `"status": "ready"` and `"connection_mode": "pdb"`. `host` is the container name because the API connects over the Docker network:

```bash
curl -s "${H[@]}" -X POST "$API/sources" -d '{"name": "my_oracle", "db_name": "MYPDB", "host": "my-oracle",
  "port": 1521, "username": "c##dbzuser", "password": "DbzCdc_2026"}' | tee /tmp/source.json | pretty
SID=$(python3 -c 'import json; print(json.load(open("/tmp/source.json"))["id"])'); echo "SID=$SID"
```

**4c. Test the connection and CDC prerequisites.** Checks ARCHIVELOG, supplemental logging and the CDC user's privileges; every entry in `checks` should be `"ok"`:

```bash
curl -s "${H[@]}" -X POST "$API/sources/$SID/test" | pretty
```

**4d. Preview the pipeline.** Validates the selection without creating anything. It shows `"valid": true`, the namespace `crm_my_oracle_mypdb`, the Kafka topic, the ClickHouse view and table names, each column's type and the planned DDL:

```bash
BODY='{"name": "my_customers", "source_id": "'$SID'", "prefix": "crm", "include_tables": ["APP.CUSTOMERS"]}'
curl -s "${H[@]}" -X POST "$API/pipelines/preview" -d "$BODY" | pretty
```

**4e. Create the pipeline.** Saves the pipeline and its table mapping, and reserves the namespace. Nothing runs yet (`"status": "CREATED"`):

```bash
curl -s "${H[@]}" -X POST "$API/pipelines" -d "$BODY" | tee /tmp/pipeline.json | pretty
PID=$(python3 -c 'import json; print(json.load(open("/tmp/pipeline.json"))["id"])'); echo "PID=$PID"
```

**4f. Start the pipeline.** Returns `202` at once. In the background it creates the ClickHouse table and view and the Kafka topics, then registers the Debezium connector, which copies the existing rows (snapshot) and then streams changes:

```bash
curl -s "${H[@]}" -X POST "$API/pipelines/$PID/start" | pretty
```

**4g. Check the status.** Repeat until `"status": "RUNNING"` and `"snapshot_status": "completed"`; `connector` shows the Debezium connector and task state:

```bash
curl -s "${H[@]}" "$API/pipelines/$PID/status" | pretty
```

**4h. Look at the data in ClickHouse.** Queries the deduplicated view; it should show the 3 rows from Oracle:

```bash
CH=(docker compose exec -T clickhouse clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD")
"${CH[@]}" -q "SELECT * FROM replication.crm_my_oracle_mypdb__APP__CUSTOMERS ORDER BY CUSTOMER_ID FORMAT PrettyCompact"
```

**5. Insert new data**, as `APP` rather than SYS, and watch it arrive:

```bash
docker exec -i my-oracle sqlplus -s APP/App_2026@//localhost:1521/MYPDB <<'SQL'
INSERT INTO CUSTOMERS VALUES (4, 'Dan Brown', 'dan@example.com', 75.25, SYSTIMESTAMP);
UPDATE CUSTOMERS SET BALANCE = 2000.00 WHERE CUSTOMER_ID = 1;
DELETE FROM CUSTOMERS WHERE CUSTOMER_ID = 3;
COMMIT;
SQL
"${CH[@]}" -q "SELECT * FROM replication.crm_my_oracle_mypdb__APP__CUSTOMERS ORDER BY CUSTOMER_ID FORMAT PrettyCompact"
```

Clean up with `curl -s "${H[@]}" -X DELETE "$API/pipelines/$PID"` and `docker compose -f tests/oracle/docker-compose.yml down -v`.

### Removing everything

```bash
scripts/clean_up.sh                 # lists what will be deleted, asks, then deletes all API, Kafka, ClickHouse and Oracle data
scripts/clean_up.sh --yes           # without the question
scripts/clean_up.sh --start --yes   # full reset: delete everything, then start the stack again, empty (no Oracle)
```

Docker images are kept, so the next `docker compose up -d --build` starts quickly.

### Connecting to Oracle and port forwarding

Every Oracle connection needs four things: **address, port, service name and user/password**. The service name is the PDB (for example `MYPDB`) or, for a non-CDB database, the database service. It is the same value as the API's `db_name`.

**Port-forward a remote database to your machine** when it isn't directly reachable:

```bash
# Through an SSH jump/bastion host: local port 1521 -> db-server:1521
ssh -N -L 1521:db-server.internal:1521 you@bastion.example.com
# Kubernetes
kubectl port-forward svc/oracle 1521:1521 -n databases
# A Docker container without published ports
docker run --rm -p 127.0.0.1:1521:1521 --network <its network> mirror-docker.runflare.com/alpine/socat TCP-LISTEN:1521,fork TCP:<container>:1521
```

Leave the command running. The database is then reachable at `localhost:1521`.

**Connect to it** to check the address and credentials:

```bash
# sqlplus installed locally
sqlplus 'sys/"<password>"@//localhost:1521/MYPDB as sysdba'
# no Oracle client: use the sqlplus in the Oracle image
docker run --rm -it --network host --entrypoint sqlplus mirror-docker.runflare.com/gvenzl/oracle-free:23.26.3-slim 'sys/"<password>"@//localhost:1521/MYPDB as sysdba'
```

GUI tools (DBeaver, SQL Developer, DataGrip) use the same settings:
- Host `localhost`, port `1521`.
- Connection type **Service name** `MYPDB`.
- User `sys`, role `SYSDBA`, to enable CDC. For browsing, connect as a normal user, for example `APP`.

For the databases in this repository:

| Database | Address | Service | SYSDBA user / password | App user / password |
|---|---|---|---|---|
| Demo | `localhost:1521` | `ORCLPDB1` | `sys` / `DemoSys_2026` | `HR` / `HrDemo_2026` |
| Playground | `localhost:1522` | `PLAYPDB` | `sys` / `PlaySys_2026` | `SHOP` / `ShopDemo_2026` |
| Your own | `localhost:1523` | `MYPDB` | `sys` / `MySys_2026` | `APP` / `App_2026` |

**Then enable CDC through the forward.** Put `ORACLE_HOST="localhost"`, the forwarded `ORACLE_PORT`, `ORACLE_SERVICE` and the SYSDBA user/password at the top of `scripts/enable_cdc.sh` and run it.

When you register the database with the API, use the address **the API container** can reach: the real database host, or a host name on the Compose network. Your local port-forward is not reachable from inside the container.

## Docker Compose

The root `docker-compose.yml` only includes the four modules:

| File | Services |
|---|---|
| `docker_compose/kafka.yml` | `kafka` (Apache Kafka 4.1.1, KRaft, single broker/controller), `kafka-ui` (Kafbat UI v1.5.1) |
| `docker_compose/clickhouse.yml` | `clickhouse` (25.8.12.129) with volume and health check |
| `docker_compose/debezium.yml` | `debezium`: Kafka Connect distributed workers, built from `mirror-docker.runflare.com/debezium/connect:3.7.1.Final` plus the Oracle JDBC driver `ojdbc11 23.26.0.0.0` (checksum-verified) |
| `docker_compose/services.yml` | `postgres` (16.10), `migrate` (one-shot `alembic upgrade head`), `api`, `consumer` |

The Oracle databases used for the demo and tests are not part of the product stack: `tests/demo/docker-compose.yml` (`oracle`, PDB `ORCLPDB1`, port 1521) and `tests/playground/docker-compose.yml` (`playground-oracle`, PDB `PLAYPDB`, port 1522), both `mirror-docker.runflare.com/gvenzl/oracle-free:23.26.3-slim`. They join the stack's network, so start the stack first.

```bash
docker compose up -d --build                 # start (migrations run before api/consumer)
docker compose config --quiet                # validate all included files
docker compose ps
docker compose logs -f api consumer
docker compose up -d --scale consumer=3      # more consumer replicas (one shared group)
docker compose up -d --scale debezium=3      # more Kafka Connect workers
docker compose -f tests/demo/docker-compose.yml up -d   # demo Oracle (separate file, joins the stack's network)
docker compose down                          # stop (volumes kept); add -v to delete data
```

Published ports, all bound to localhost:

| Service | Port |
|---|---|
| API / Swagger | `${API_HOST_PORT:-8000}` (`/docs`) |
| Kafbat UI | `${KAFKA_UI_HOST_PORT:-8080}` |
| ClickHouse HTTP | 8123 |
| demo Oracle | 1521 |

Kafka Connect, Kafka and PostgreSQL are reachable only on the Compose network.

## Configuration

All settings are environment variables (`.env`, validated at startup by Pydantic Settings). They describe global infrastructure only. Sources, pipelines, filters, prefixes and mappings live in PostgreSQL.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `POSTGRES_PASSWORD` | yes | | metadata database password (`POSTGRES_HOST/PORT/DB/USER` default to the Compose service) |
| `CLICKHOUSE_PASSWORD` | yes | | password of the single, global ClickHouse user (`CLICKHOUSE_HOST/PORT/USER/SECURE`) |
| `CLICKHOUSE_DATABASE` | | `replication` | destination database for every pipeline |
| `API_KEY` | yes | | API key of the `default` tenant (registered at API start) |
| `ENCRYPTION_KEY` | yes | | Fernet key used to encrypt Oracle passwords at rest |
| `KAFKA_BOOTSTRAP_SERVERS` | | `kafka:9092` | |
| `KAFKA_CONNECT_URL` | | `http://debezium:8083` | private Kafka Connect REST endpoint |
| `KAFKA_CONSUMER_GROUP` | | `clickhouse-replication` | shared consumer group |
| `CONSUMER_BATCH_SIZE` / `CONSUMER_FLUSH_INTERVAL_SECONDS` | | `10000` / `1` | defaults; each pipeline may override them |
| `LOG_LEVEL`, `LOG_DIR` | | `INFO`, `/logs` | |
| `API_HOST_PORT`, `KAFKA_UI_HOST_PORT` | | `8000`, `8080` | host ports for the API and Kafbat UI |

To use an external ClickHouse instead of the bundled one, set the `CLICKHOUSE_*` variables. There is no destination registration: clients can never choose a ClickHouse host, database or credentials.

Migrations: `docker compose run --rm migrate` (= `alembic upgrade head`). Create a new revision with `alembic revision --autogenerate -m "..."` against a development database, and downgrade with `alembic downgrade -1`. The application never calls `create_all`.

## Oracle prerequisites

**Quickest way:** put the database address, port, service name and a SYSDBA user/password at the top of `scripts/enable_cdc.sh` and run it. Over a normal network connection, or a port-forward, it enables CDC for **all tables**:
1. minimal and ALL COLUMNS supplemental logging, database-wide;
2. the CDC user with the Debezium privileges;
3. a check that ARCHIVELOG mode is on.

ARCHIVELOG is usually already on, because backups need it. Switching it on restarts the instance, which can't be done remotely: a stopped instance leaves the listener. So the script never restarts the database. If ARCHIVELOG is off, it prints "Please restart the database" with the exact commands to run manually on the database server, and you run it again afterwards. Every step checks first, so the script is safe to re-run. It needs a local `sqlplus` or Docker; with Docker it uses the Oracle image as the client.

Administrative, one-time setup (equivalent SQL scripts in `tests/playground/oracle/`, run by a DBA, never by the application):

1. **`setup_logminer.sql`** (SYSDBA, CDB root): ARCHIVELOG mode (requires a restart) and minimal supplemental logging. Size `db_recovery_file_dest` and keep archived logs longer than your longest possible connector outage. Debezium cannot resume from an SCN whose logs are gone; a resync is then required.
2. **Table-level supplemental logging** for every captured table: `ALTER TABLE s.t ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`. Alternatively, enable `ALL COLUMNS` logging for the whole database, which is simplest for "all tables" pipelines that pick up new tables. Preview warns about tables without it.
3. **`create_cdc_user.sql <password>`** (SYSDBA, CDB root): creates the common user `C##DBZUSER` with exactly the privileges listed in the Debezium 3.7 documentation (no DBA role), plus quota for Debezium's small `LOG_MINING_FLUSH` table.

Supported versions:
- Debezium 3.7 supports Oracle 19c, 21c, 23ai and 26ai (Enterprise/Standard).
- The demo and the tests ran on Oracle AI Database 26ai Free (23.26.3) in CDB/PDB mode.
- The Oracle JDBC driver is `ojdbc11` 23.26.

**Connection modes.** The public request has only `name` (your label) and `db_name` (the Oracle service of the PDB or non-CDB database). `POST /sources` and `POST /sources/{id}/test` connect to `host:port/db_name` and resolve the rest internally:

| Discovered situation | Mode | Debezium config |
|---|---|---|
| `V$DATABASE.CDB = 'NO'` | `non_cdb` | `database.dbname = db_name` |
| PDB (`CON_NAME` ≠ `CDB$ROOT`) | `pdb` | `database.dbname` = CDB root service (`V$DATABASE.NAME`, then `NAME.DB_DOMAIN`), `database.pdb.name` = `CON_NAME` |
| connected to `CDB$ROOT` | rejected (422) | register the PDB service instead |

The test also verifies that the CDB root service is reachable with the same credentials, which Debezium requires. If it isn't, you get an actionable 422. Fix it on the Oracle side: make the CDC user a common user with `CREATE SESSION`/`SET CONTAINER` granted `CONTAINER=ALL`, and have the listener register the root service under the CDB name. Prerequisite checks reported: ARCHIVELOG, minimal supplemental logging, `LOGMINING`, `SELECT ANY TRANSACTION`, and warnings for `SELECT/FLASHBACK ANY TABLE`.

**Native objects are never captured.**
- Owners must have `ALL_USERS.ORACLE_MAINTAINED = 'N'`. A hardcoded list (`SYS`, `SYSTEM`, `XDB`, `MDSYS`, `CTXSYS`, …) is a second safety net, and the CDC account's own schema is excluded too.
- Tables must be real heap/IOT tables. The filter excludes:
  - temporary, nested and secondary tables;
  - recycle-bin tables (`BIN$…`);
  - IOT overflow/mapping segments;
  - external tables, materialized-view containers and MV logs;
  - AQ queue tables.
- The same rule is used for discovery, preview, connector filters and dynamic discovery, and client filters cannot bypass it. If `ORACLE_MAINTAINED` is unavailable, registration fails rather than guessing.

> **Important (Debezium behaviour):** LogMiner ignores DDL issued by `SYS`/`SYSTEM`. If you run DDL on a captured table as SYSDBA, Debezium keeps the old schema (for example, a dropped column keeps arriving as NULL), and this platform cannot detect it. Run application DDL as the schema owner or another non-SYS user. This was observed during testing.

## REST API and UI flow

Every endpoint lives under `/api/v1` and requires the header `X-API-Key: <key>`. Swagger with request examples: `/docs`. Errors are JSON `{"detail": ..., ...}` with these status codes:

| Code | Meaning |
|---|---|
| 400 | bad request |
| 401 | missing or invalid key |
| 404 | not found, or not owned by the caller's tenant |
| 409 | conflict; includes a `conflicts` list of `{kind, name, reason}` |
| 422 | validation; includes `errors` |
| 503 | infrastructure unavailable |

```bash
API=http://localhost:8000/api/v1; H=(-H "X-API-Key: $API_KEY" -H "Content-Type: application/json")
```

**1. Register Oracle and test it**

```bash
curl -s "${H[@]}" -X POST $API/sources -d '{"name":"customer_oracle","db_name":"ORCLPDB1","host":"192.168.1.100",
  "port":1521,"username":"c##dbzuser","password":"example_password"}'
# -> {"id":"…","name":"customer_oracle","db_name":"ORCLPDB1","status":"ready","connection_mode":"pdb","password":"********",…}
curl -s "${H[@]}" -X POST $API/sources/$SID/test      # -> {"status":"ready","checks":[{"name":"archivelog","status":"ok"},…]}
curl -s "${H[@]}" $API/sources            # list; GET/PATCH/DELETE /sources/{id}
```

`PATCH` changes host, port or credentials, re-tests the source and refreshes the connectors. `name` and `db_name` cannot change while the source has pipelines. `DELETE` returns 409 while pipelines exist. Passwords are never returned or logged.

**2. Browse eligible schemas → tables → columns**

```bash
curl -s "${H[@]}" "$API/sources/$SID/schemas"                                   # {"items":[{"name":"HR","table_count":3},…]}
curl -s "${H[@]}" "$API/sources/$SID/tables?schema=HR&search=EMP&limit=100&offset=0"
curl -s "${H[@]}" "$API/sources/$SID/tables/HR/EMPLOYEES"                       # table + columns (UI page model)
curl -s "${H[@]}" "$API/sources/$SID/tables/HR/EMPLOYEES/columns"
```

Exact Oracle names and case are preserved. URL-encode quoted identifiers, e.g. `tables/HR/My%20Table`. Each column carries `oracle_type`, `precision`, `scale`, `nullable`, `primary_key`, `selected` (the default), `recommended_target_name`, `recommended_target_type`, `allowed_target_types`, `supported` and `warning`. All of these come from the same type engine the consumer and DDL generator use.

**3. Preview, then create and start**

```bash
# All eligible schemas/tables/columns with defaults:
curl -s "${H[@]}" -X POST $API/pipelines/preview -d '{"name":"full_replication","source_id":"'$SID'","prefix":"analytics"}'
# Schema-only filter / table-only filter / exclusions:
'{"name":"hr","source_id":"…","prefix":"hr_all","include_schemas":["HR"]}'
'{"name":"two","source_id":"…","prefix":"two","include_tables":["HR.EMPLOYEES","SALES.ORDER_ITEMS"]}'
'{"name":"most","source_id":"…","prefix":"most","exclude_tables":["HR.AUDIT_LOG"],"exclude_schemas":["SALES"]}'
# Custom mapping: rename table and columns, deselect columns (including the visible PK), override a type:
curl -s "${H[@]}" -X POST $API/pipelines -d '{"name":"employee_analytics","source_id":"'$SID'","prefix":"analytics_hr",
  "include_tables":["HR.EMPLOYEES"],
  "table_mappings":[{"source_schema":"HR","source_table":"EMPLOYEES","target_table_name":"staff","columns":[
    {"source_name":"ID","selected":false},
    {"source_name":"NAME","selected":true,"target_name":"first_name","target_type":"Nullable(String)"},
    {"source_name":"SALARY","selected":true,"target_name":"salary_amount","target_type":"Nullable(Decimal(18,2))"}]}],
  "snapshot_mode":"initial","schema_evolution":"safe_changes","batch_size":10000,"flush_interval_seconds":1}'
curl -s "${H[@]}" -X POST $API/pipelines/$PID/start    # 202; provisioning runs in the background
```

Preview returns, without reserving anything:
- `valid`, `namespace`, `connector_name` and the infrastructure `topics`;
- per table: the full `target_view`/`target_table`, the data `topic`, `hidden_key_columns`, each column's recommended and chosen type, `warnings`, `errors` and the planned `ddl`;
- `blocked_tables` (unsupported tables, each with a reason);
- `conflicts`.

Creation repeats every check; it never trusts an earlier preview.

**Selection semantics.**
- `include_schemas` that is missing, null or empty means all eligible schemas. The same goes for `include_tables` within the selected schemas. When both are given, the intersection is used and conflicts are reported.
- `exclude_tables` / `exclude_schemas` remove objects.
- Table names are exact `SCHEMA.TABLE` identifiers, escaped into one Debezium `table.include.list`.
- A table without a mapping uses the defaults. A mapping with `columns` is an explicit projection: only `selected: true` entries are visible, and omitted columns are not selected. Hidden key columns are always kept.
- Duplicate or unknown columns, mappings outside the scope, reserved names (`_cdc_*`), invalid or lossy types, and explicitly selected unsupported tables are rejected with 422.
- In all-tables mode, unsupported tables are listed as `unsupported` with a reason instead of failing the pipeline.

**4. Operate and monitor**

```text
GET    /pipelines?source_id=&status=&limit=&offset=     GET /sources/{id}/pipelines
GET    /pipelines/{id}       PATCH /pipelines/{id}       DELETE /pipelines/{id}
POST   /pipelines/{id}/start | pause | resume | restart | resync
GET    /pipelines/{id}/status   (lifecycle, connector/task state, snapshot, replication_status: replicating|partial|blocked)
GET    /pipelines/{id}/tables   (mapping, schema version, per-table metrics)
GET    /pipelines/{id}/metrics  (events applied, failed batches, consumer lag, last insert/event time, throughput, units)
GET    /pipelines/{id}/errors   (sanitized, deduplicated, with topic/partition/offset)
GET    /dashboard/overview?source_id=&status=&limit=&offset=
GET    /health   /ready   /metrics (Prometheus)
```

## Naming, namespaces and ownership

```text
namespace = <prefix>_<source name>_<db_name>      lowercased; each token [a-z0-9]+ words joined by single "_"
Connector:              oracle-analytics_customer_oracle_orclpdb1
Debezium topic.prefix:  analytics_customer_oracle_orclpdb1
Data topics:            analytics_customer_oracle_orclpdb1.HR.EMPLOYEES       (source schema/table, never the target name)
Schema change topic:    analytics_customer_oracle_orclpdb1
Schema history:         analytics_customer_oracle_orclpdb1.schema-history     (Debezium-internal, never consumed as data)
Signal topic:           analytics_customer_oracle_orclpdb1.signal             (blocking-snapshot requests)
ClickHouse view:        replication.analytics_customer_oracle_orclpdb1__HR__EMPLOYEES
ClickHouse table:       replication.analytics_customer_oracle_orclpdb1__HR__EMPLOYEES__cdc
Custom target suffix:   replication.analytics_hr_customer_oracle_orclpdb1__HR__staff
```

Encoding rules:
- Tokens are validated and never truncated.
- In ClickHouse names, characters outside `[A-Za-z0-9_]` are encoded as `_xHH_`. Debezium replaces characters that are invalid for Kafka with `_`.
- All derived names are checked for duplicates, including names that collide after encoding or a user rename, names differing only by case, and Kafka's 249-character limit.

Kafka Connect's `_connect_configs`, `_connect_offsets` and `_connect_status` topics, and Kafka's internal topics, belong to the infrastructure and are exempt from the namespace convention.

**Collision checks (409).** Preview, create and every start check the following:
- PostgreSQL: a namespace is reserved by inserting the pipeline row under a global unique constraint, which is atomic under concurrency; destination tables and topics are unique.
- Kafka: the topic `namespace` itself and any topic starting with `namespace.`.
- Kafka Connect: the connector name.
- ClickHouse: any object in `system.tables`, including views, starting with `namespace__`.

Unowned existing objects are reported and never adopted, dropped or overwritten. Ownership is explicit:
- ClickHouse tables and views carry `COMMENT 'cdc-pipeline:<pipeline id>'`;
- Kafka topics are recorded in the pipeline's `owned_topics` before creation;
- the connector is recorded before its first `PUT`.

Restarting the same pipeline reuses its verified resources. External systems cannot be locked together with PostgreSQL, so a concurrent external creation is detected on the next check and fails safely.

**Delete and cleanup.** `DELETE /pipelines/{id}` removes the connector and its secret and stops consumer writes. Topics, ClickHouse objects and the namespace reservation are **retained**, as a tombstone row. To reclaim a namespace, an administrator must:
1. drop the pipeline's ClickHouse view and `__cdc` table and delete its `namespace*` Kafka topics;
2. remove its Kafka Connect offsets if needed;
3. delete the pipeline row in PostgreSQL (`DELETE FROM pipelines WHERE id = …`, which cascades to its mappings).

The source can then be deleted.

## Type mapping and destination tables

| Oracle | ClickHouse default | Notes / alternatives |
|---|---|---|
| NUMBER(1–2,0) / (3–4,0) / (5–9,0) / (10–18,0) | Int8 / Int16 / Int32 / Int64 | wider ints, `Decimal(P,0)`, `String` |
| NUMBER(19–38,0), negative scale | Decimal(P−S,0) (Int* when it fits) | NUMBER(5,−2) → Int32 |
| NUMBER(P,S) | Decimal(max(P,S),S) | any Decimal with ≥ S scale and ≥ P−S integer digits, `String` |
| NUMBER (unbounded), FLOAT | String (exact decimal text) | FLOAT may choose `Float64` (approximate, warned) |
| BINARY_FLOAT / BINARY_DOUBLE | Float32 / Float64 | |
| VARCHAR2, NVARCHAR2, CHAR, NCHAR | String | CHAR keeps Oracle's padding |
| DATE | DateTime64(0) | interpreted as UTC wall-clock |
| TIMESTAMP(n) | DateTime64(n) | nanoseconds preserved (integer ticks, no float or datetime) |
| TIMESTAMP WITH [LOCAL] TIME ZONE | String (ISO-8601 with offset) | `DateTime64(n)` = UTC instant |
| INTERVAL YEAR TO MONTH / DAY TO SECOND | String (ISO-8601 duration) | |
| RAW | String (raw bytes) | |
| CLOB, NCLOB, BLOB, XMLTYPE, LONG, BFILE, user types, virtual columns | **unsupported** | listed with a reason; deselected by default, rejected if selected |

How the rules apply:
- Nullable Oracle columns become `Nullable(T)`.
- Overrides are accepted only from the safe grammar `Int8|Int16|Int32|Int64|Float32|Float64|String|Decimal(P,S)|DateTime64(n)`, optionally wrapped in `Nullable(...)`. They are validated against the source column (precision, scale, overflow, nullability); raw SQL is never accepted.
- Values are converted with `Decimal` (100-digit context) and integer epoch ticks, never through `float` unless the target is a Float.
- Conversion errors, overflow, out-of-range timestamps (ClickHouse supports 1900–2299), unavailable-value placeholders and NULLs in non-nullable columns **block the table**; they are never written as wrong values.

Physical table and view (the custom example above, with the PK hidden from the view):

```sql
CREATE TABLE replication.analytics_hr_customer_oracle_orclpdb1__HR__staff__cdc (
    `_cdc_key_1` Int64,                       -- hidden source PK (always present, lossless, ordered)
    `first_name` Nullable(String),
    `salary_amount` Nullable(Decimal(18,2)),
    `_cdc_version` UInt128,                   -- Oracle SCN << 32 | Kafka offset (low 32 bits)
    `_cdc_deleted` UInt8 DEFAULT 0
) ENGINE = ReplacingMergeTree(`_cdc_version`, `_cdc_deleted`) ORDER BY (`_cdc_key_1`)
  COMMENT 'cdc-pipeline:<id>';
CREATE OR REPLACE VIEW replication.analytics_hr_customer_oracle_orclpdb1__HR__staff AS
SELECT `first_name`, `salary_amount` FROM ….__staff__cdc FINAL WHERE `_cdc_deleted` = 0;
```

Row identity is kept separate from the visible projection:
- Hidden `_cdc_key_N` columns always store the source primary key, ordered, with lossless types. A selected PK also appears as a normal visible column with the user's name and type.
- Deletes and key changes use the hidden keys.
- Deletes are inserted as versioned markers (no mutations). Their non-key columns hold typed placeholders that are never visible through the view, and the cleanup removes them along with the deleted row.
- Tables without a primary key are not replicated.

**FINAL performance.** The view deduplicates at query time with `FINAL`. Recent ClickHouse versions do this efficiently in parallel, but it still costs more than a plain scan on very large tables. For heavy analytics, query the view with selective filters on the key, or build aggregates from it.

**Only the latest state is kept.** Each physical table is created with ClickHouse's cleanup merges enabled, so background merges keep only the newest version of each row and physically remove deleted rows. In addition, every 10 minutes the API runs `OPTIMIZE TABLE … FINAL CLEANUP` on any table that still holds old versions or delete markers; a table that is a single data part is never merged by itself. Between those cleanups, the physical table may briefly hold extra versions, and the view's `FINAL` hides them. Removing delete markers is safe for replays: Kafka replays every change in order, including the delete.

## Consistency model

- **At-least-once delivery, idempotent result.**
  - Auto-commit is off.
  - The committed offset per partition is the lowest event not yet written, so the consumer never commits past a failed, deferred or buffered event.
  - Every table topic has **one partition**, so all changes of a row, including primary-key changes, stay in one ordered stream.
  - `_cdc_version = SCN × 2³² + (Kafka offset mod 2³²)`. The Oracle SCN orders the changes and never resets, so versions stay correct even if a Kafka topic is deleted and recreated or offsets are reset. The offset only orders changes that share an SCN. Versions are deterministic: replaying after a crash rewrites identical versions and the logical view is unchanged.
- Snapshot events precede streaming events in the same topic, so a snapshot can never overwrite newer changes. Blocking snapshots (new tables, resync) read the current state; changes streamed around them converge to the latest state.
- **Eventually consistent.** Duplicates may exist physically for a while. Cross-table Oracle transactions are not atomic in ClickHouse. A Kafka tombstone (null value) is skipped; deletes come from Debezium `d` events.
- Rebalances flush and commit the revoked partitions. Anything unflushed is re-read by the new owner.
- No exactly-once delivery is claimed.

## Schema evolution

Debezium's public schema change topic (`<namespace>`, structured `tableChanges`) drives schema evolution. Debezium is configured with `log.mining.strategy=hybrid`, because the default `online_catalog` does not track DDL. Every applied change is stored as a new row in `schema_versions`, and DDL for a destination table is serialised with a PostgreSQL advisory lock.

| Oracle change | Behaviour |
|---|---|
| New eligible table (all-tables / schema mode) | detected by discovery every 5 minutes, or immediately on `POST /start`. The platform creates the table and view, adds the table to the connector filter, and backfills it with a **blocking snapshot** over the Kafka signal channel (no signaling table in Oracle) |
| Add nullable column | `ALTER TABLE … ADD COLUMN` plus a view refresh (default mapping); explicit projections leave it **unselected** |
| VARCHAR2 length change | no-op |
| Compatible widening (e.g. NUMBER(12,2)→(16,2), NOT NULL→NULL) | `MODIFY COLUMN` when the column uses the default type; overrides are kept if they still fit |
| Add NOT NULL column (needs backfill), drop/rename a selected column, incompatible type change, PK change, TRUNCATE | the **table is blocked** with a reason (other tables continue); fix it with `POST /resync` |
| Drop table | destination preserved, table marked `source_dropped` |

Data and schema topics are not ordered relative to each other. An event that does not match the current mapped schema (an unknown field or a missing original column), or whose value does not fit, is **deferred**: its partition is paused and re-read from Kafka. Once the schema event arrives, the event is applied. After 2 minutes without a compatible schema, the table is blocked. Schema-topic partitions are never paused by data partitions.

## Pipeline lifecycle

States: `CREATED`, `STARTING`, `SNAPSHOTTING`, `RUNNING`, `PAUSED`, `RESYNCING`, `FAILED` (transient, retried automatically, or a failed connector task), `BLOCKED` (needs user action, e.g. a conflict or an invalid config) and `STOPPED` (deleted). The desired status is stored separately; table-level states are `pending`, `active`, `blocked`, `unsupported` and `source_dropped`.

- **start**: idempotent. Revalidates ownership, creates or verifies the ClickHouse tables and views, creates the topics, writes the secret, validates and `PUT`s the connector config, then lets the snapshot and streaming run. A partially completed start is finished by the reconcile loop.
- **pause**: pauses the connector and stops consumer writes for the pipeline. In-flight batches of revoked partitions are flushed. New changes wait in the Oracle redo/archive logs, and already-produced events wait in Kafka.
- **resume**: continues from the durable offsets.
- **restart**: restarts the connector and tasks; identity and offsets are unchanged.
- **resync**: an explicit rebuild, optionally with a new selection or mapping.
  1. The consumers stop writing the pipeline.
  2. Its own ClickHouse objects are dropped and recreated.
  3. The current end offsets are recorded, so the old generation is skipped.
  4. The connector config is updated and a blocking snapshot of every table is requested.

  **The views are unavailable or incomplete until the snapshot has been applied.**
- **PATCH**: `name`, `batch_size`, `flush_interval_seconds` and `schema_evolution` can change at any time. Selection and mapping changes are only allowed before the first start; after that, use `resync`. Source offsets are never reset silently.

## Monitoring and logs

- **Kafbat UI** at <http://localhost:8080> (`KAFKA_UI_HOST_PORT`): brokers, topics and messages, consumer groups and lag, and the Kafka Connect connectors.
- **Dashboard API** (`/dashboard/overview`, `/pipelines/{id}/metrics|tables|errors|status`). Each response includes its measurement time and units, and fields that were not measured are null.
  - `events_applied` counts delivered change events (replays are counted again); it is not a count of unique rows.
  - Consumer lag (Kafka) is different from source lag (Oracle → Kafka), which is not measured.
  - A RUNNING connector or zero lag does not prove the destination is in sync; use `last_insert_at`, `last_event_source_at` and the table states.
- **Prometheus** `/metrics`: low-cardinality gauges per namespace (`cdc_events_applied`, `cdc_failed_batches`, `cdc_blocked_tables`) plus process metrics.
- **Application logs**: standard `logging`, UTC timestamps, level, logger and `service-hostname`. Logs go to stdout and to `logs/<service>-<hostname>.log` in the repository (mounted at `/logs`), one file per replica, rotated at 10 MB with 5 backups. Logs contain batch summaries, lifecycle, connector, schema and error events, but never row values or credentials.

```bash
docker compose logs -f api consumer debezium   # container logs (third-party images keep their native logging)
tail -f logs/consumer-*.log
```

## Security

- API keys are sent in the `X-API-Key` header and stored as SHA-256 hashes; each key belongs to a tenant. Every source and pipeline is tenant-scoped (another tenant gets 404). `API_KEY` seeds the `default` tenant. To add a tenant or key, run `docker compose exec api python -m app.security create-key <tenant>`; the key is printed once.
- Oracle passwords are Fernet-encrypted in PostgreSQL and never returned or logged. Debezium reads them through Kafka's `DirectoryConfigProvider` from a private volume (`/secrets/<connector>/password`, mode 0600) that only the API (read-write) and Connect (read-only) mount. The connector config only contains `${dir:…:password}`, so the Kafka Connect REST API never exposes the plaintext.
- Oracle queries use bind variables. ClickHouse identifiers are quoted and types come only from the validated grammar.
- Kafka Connect is not published outside the Compose network.
- Hosts you register are a network boundary: in production, restrict the API's egress to authorised Oracle networks. Use TLS and authentication for Kafka, Connect, ClickHouse and PostgreSQL in production; the development stack uses PLAINTEXT.
- A shared Kafka/Connect/ClickHouse cluster gives **logical** isolation (namespaces, ownership checks), not strong security isolation. Do not give tenants direct ClickHouse or Kafka access without your own grants or ACLs per namespace.
- Commit only `.env.example`; `.env` and `logs/*` are git-ignored.

## Testing

```bash
pip install -e '.[dev]'
pytest                                   # unit tests (55): type mapping incl. negative/oversized scales, nullability,
                                         # composite keys, unsupported types, quoting, DDL, event parsing (r/c/u/d/t,
                                         # tombstones, PK change), decimal/temporal/binary conversion, versions,
                                         # contiguous commits, schema diff, selection semantics, projections, collisions
scripts/demo.sh                                # starts the stack + demo Oracle (or: docker compose -f tests/demo/docker-compose.yml up -d)
pytest -m integration tests/integration -v    # real Oracle → Debezium → Kafka → consumer → ClickHouse
```

The integration suite runs against the live stack, with nothing mocked. It covers:
- registration and the name/db_name contract;
- native-schema exclusion;
- discovery and recommendations;
- create/start and the snapshot;
- insert, update and delete, a primary-key change, and adding a nullable column;
- a second pipeline with a renamed table and columns, a deselected PK and a type override;
- duplicate-namespace 409;
- explicit projections not picking up new columns;
- a consumer SIGKILL before commit, and a full offset replay;
- a ClickHouse outage;
- a rebalance under load;
- an unsupported schema change blocking only one table;
- a new table in schema mode being backfilled;
- dashboard masking and the absence of credentials in `/logs`.

See the test file header for prerequisites; tests use random names so the suite can be re-run against the same stack.

## Troubleshooting

| Symptom | Check |
|---|---|
| Source status `prerequisites_missing` / `invalid` | `POST /sources/{id}/test` lists failing checks with the fix (ARCHIVELOG, supplemental logging, grants, CDB root service). |
| Pipeline `FAILED` with a connector trace | `GET /pipelines/{id}/errors` (kind `connector_failed`) and `docker compose logs debezium`. Fix the cause (e.g. `ORA-01950` quota, missing archive logs), then `POST /restart`. |
| Pipeline `BLOCKED` | `status_detail` lists conflicts or Debezium validation errors; correct them and `POST /start` again. |
| Table `blocked` | `GET /pipelines/{id}/tables` gives the reason (schema change, truncate, conversion); resolve and `POST /resync`. |
| Data not arriving | Kafbat UI: are the topic offsets growing (capture side) and is the group lag shrinking (consumer)? `logs/consumer-*.log` shows deferred partitions. |
| Schema change not applied | Was the DDL issued by SYS/SYSTEM? Debezium ignores it (see [Oracle prerequisites](#oracle-prerequisites)). |
| Port already in use | Set `API_HOST_PORT` / `KAFKA_UI_HOST_PORT` in `.env`. |
| `logs/` not writable | The containers run as uid 1001; `chmod a+rwx logs` if your host user differs. |

## Known limitations

- **Single CDC task per connector.** Each pipeline has its own connector, so every pipeline adds LogMiner load on the source. Several pipelines on one Oracle database each mine the redo independently.
- **LOB/XML columns** are not replicated: with `lob.enabled=false`, LogMiner streaming emits placeholders for them. They are flagged and excluded with `column.exclude.list`.
- **Only primary keys** provide row identity; tables with only unique keys are listed as unsupported.
- **Column filtering at the source.** Deselected non-key columns are removed at the source with `column.exclude.list`. Columns added to Oracle later do appear in Kafka for explicit projections (they stay unselected in ClickHouse), so Kafka itself is not a data-minimization boundary.
- **Heartbeats are disabled.** CDB mode needs a heartbeat table in Oracle. On a capture set that rarely changes, the stored SCN can fall behind, so keep archive logs long enough.
- **Topic retention** is 7 days for data topics and unlimited for schema topics. A consumer outage longer than retention requires `resync`.
- **Blocking snapshots of empty tables.** For new tables and resyncs, completion is detected from the snapshot's last event. When every snapshotted table is empty, `snapshot_status` stays `requested` (data is still correct).
- **Integration-test coverage.** Tested against Oracle 26ai Free only. Other editions and versions, RAC and standby capture are untested.
- **Single-host Compose.** This is a development topology. Production needs replicated Kafka (RF ≥ 3), several Connect workers and TLS. Kubernetes is out of scope.
