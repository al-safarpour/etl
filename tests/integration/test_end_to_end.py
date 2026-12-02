"""End-to-end tests against the real Docker Compose stack and the demo Oracle database.

Prerequisites:  docker compose up -d --build && docker compose -f tests/demo/docker-compose.yml up -d
                (and the demo Oracle reported healthy), or simply run scripts/demo.sh once
Run:            pytest -m integration tests/integration -v

They use real Oracle, Debezium, Kafka, the Python consumer and ClickHouse; nothing is mocked.
Each run uses random object names so it can be repeated against the same stack.
"""

import os
import secrets
import subprocess
import time
from pathlib import Path

import clickhouse_connect
import httpx
import oracledb
import pytest

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
ENV = {k: v for k, _, v in (line.partition("=") for line in (ROOT / ".env").read_text().splitlines()) if k and not k.startswith("#")} \
    if (ROOT / ".env").exists() else {}
API = f"http://localhost:{ENV.get('API_HOST_PORT', '8000')}"
RUN = secrets.token_hex(3)
SYS_PASSWORD = os.environ.get("DEMO_ORACLE_SYS_PASSWORD", "DemoSys_2026")
CDC_PASSWORD = os.environ.get("DEMO_CDC_PASSWORD", "DbzCdc_2026")


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


@pytest.fixture(scope="module")
def api():
    try:
        httpx.get(f"{API}/health", timeout=5).raise_for_status()
    except httpx.HTTPError:
        pytest.skip("API is not running; start the stack and the demo Oracle first (scripts/demo.sh)")
    with httpx.Client(base_url=f"{API}/api/v1", headers={"X-API-Key": ENV["API_KEY"]}, timeout=120) as client:
        yield client


@pytest.fixture(scope="module")
def ch():
    return clickhouse_connect.get_client(host="localhost", port=8123, username=ENV["CLICKHOUSE_USER"],
                                         password=ENV["CLICKHOUSE_PASSWORD"])


@pytest.fixture(scope="module")
def ora():
    """SYSDBA session in the demo PDB; DDL/DML on test schemas is executed as the schema owner."""
    schema = f"IT_{RUN.upper()}"
    with oracledb.connect(user="sys", password=SYS_PASSWORD, dsn="localhost:1521/ORCLPDB1", mode=oracledb.AUTH_MODE_SYSDBA) as admin:
        admin.cursor().execute(f'CREATE USER {schema} IDENTIFIED BY "It_{RUN}_pw" QUOTA UNLIMITED ON USERS')
        admin.cursor().execute(f"GRANT CREATE SESSION, CREATE TABLE TO {schema}")
    # Debezium ignores DDL issued by SYS, so the schema owner runs all test DDL.
    with oracledb.connect(user=schema, password=f"It_{RUN}_pw", dsn="localhost:1521/ORCLPDB1") as conn:
        conn.autocommit = True
        yield schema, conn


def sql(conn, *statements: str) -> None:
    with conn.cursor() as cur:
        for statement in statements:
            cur.execute(statement)


def wait_for(predicate, timeout: float = 180, interval: float = 3, message: str = "condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except Exception as exc:  # the object may not exist yet
            last = exc
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {message}; last result: {last!r}")


def rows(ch, view: str, order: str) -> list[tuple]:
    return ch.query(f"SELECT * FROM {view} ORDER BY {order}").result_rows


@pytest.fixture(scope="module")
def source(api):
    response = api.post("/sources", json={"name": f"it_{RUN}", "db_name": "ORCLPDB1", "host": "oracle", "port": 1521,
                                          "username": "c##dbzuser", "password": CDC_PASSWORD})
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["status"] == "ready" and body["connection_mode"] == "pdb" and body["password"] == "********"
    return body


def test_source_contract_and_discovery(api, source, ora):
    schema, conn = ora
    sql(conn, "CREATE TABLE PEOPLE (ID NUMBER(10,0) PRIMARY KEY, NAME VARCHAR2(100), SALARY NUMBER(12,2), UPDATED_AT TIMESTAMP(6))",
        "ALTER TABLE PEOPLE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
        "INSERT INTO PEOPLE VALUES (1, 'Alice', 5000, SYSTIMESTAMP)",
        "INSERT INTO PEOPLE VALUES (2, 'Bob', 6000, SYSTIMESTAMP)")
    # Only name/db_name are accepted as naming fields.
    assert api.post("/sources", json={"name": "x", "db_name": "Y", "host": "h", "username": "u", "password": "p",
                                      "service_name": "Z"}).status_code == 422
    schemas = [s["name"] for s in api.get(f"/sources/{source['id']}/schemas").json()["items"]]
    assert schema in schemas and not {"SYS", "SYSTEM", "XDB", "MDSYS", "CTXSYS", "C##DBZUSER"} & set(schemas)
    tables = api.get(f"/sources/{source['id']}/tables", params={"schema": schema}).json()
    assert [t["name"] for t in tables["items"]] == ["PEOPLE"]
    detail = api.get(f"/sources/{source['id']}/tables/{schema}/PEOPLE").json()
    by_name = {c["source_name"]: c for c in detail["columns"]}
    assert by_name["ID"]["recommended_target_type"] == "Int64" and by_name["ID"]["primary_key"]
    assert by_name["SALARY"]["recommended_target_type"] == "Nullable(Decimal(12,2))"
    assert "Nullable(Decimal(18,2))" in by_name["SALARY"]["allowed_target_types"]
    assert all(s["password"] == "********" for s in api.get("/sources").json())


@pytest.fixture(scope="module")
def pipeline(api, source, ora, ch):
    schema, _ = ora
    body = {"name": f"it_full_{RUN}", "source_id": source["id"], "prefix": "it", "include_schemas": [schema]}
    preview = api.post("/pipelines/preview", json=body).json()
    assert preview["valid"], preview
    assert preview["tables"][0]["topic"] == f"it_it_{RUN}_orclpdb1.{schema}.PEOPLE"
    created = api.post("/pipelines", json=body)
    assert created.status_code == 201, created.text
    pipeline = created.json()
    assert api.post(f"/pipelines/{pipeline['id']}/start").status_code == 202
    view = f"replication.{pipeline['namespace']}__{schema}__PEOPLE"
    wait_for(lambda: len(rows(ch, view, "ID")) == 2, message="initial snapshot in ClickHouse")
    return pipeline | {"view": view}


def test_snapshot_insert_update_delete_and_key_change(ora, ch, pipeline):
    _, conn = ora
    sql(conn, "INSERT INTO PEOPLE VALUES (3, 'Charlie', 7000, SYSTIMESTAMP)",
        "UPDATE PEOPLE SET SALARY = 8000 WHERE ID = 1",
        "DELETE FROM PEOPLE WHERE ID = 2",
        "UPDATE PEOPLE SET ID = 30 WHERE ID = 3")
    expected = [(1, "Alice", 8000), (30, "Charlie", 7000)]
    wait_for(lambda: [(r[0], r[1], int(r[2])) for r in rows(ch, pipeline["view"], "ID")] == expected, message="CDC changes")


def test_add_nullable_column(ora, ch, pipeline):
    _, conn = ora
    sql(conn, "ALTER TABLE PEOPLE ADD EMAIL VARCHAR2(200)", "INSERT INTO PEOPLE VALUES (4, 'Dana', 9000, SYSTIMESTAMP, 'd@x.io')")
    wait_for(lambda: ch.query(f"SELECT EMAIL FROM {pipeline['view']} WHERE ID = 4").result_rows == [("d@x.io",)],
             message="new column in view")


def test_second_pipeline_custom_mapping_and_conflicts(api, source, ora, ch, pipeline):
    schema, conn = ora
    body = {"name": f"it_custom_{RUN}", "source_id": source["id"], "prefix": "itc", "include_tables": [f"{schema}.PEOPLE"],
            "table_mappings": [{"source_schema": schema, "source_table": "PEOPLE", "target_table_name": "staff", "columns": [
                {"source_name": "NAME", "target_name": "first_name"},
                {"source_name": "SALARY", "target_name": "salary_amount", "target_type": "Nullable(Decimal(18,2))"}]}]}
    duplicate = api.post("/pipelines", json=body | {"name": "dup", "prefix": "it"})
    assert duplicate.status_code == 409 and any(c["kind"] == "namespace" for c in duplicate.json()["conflicts"])
    bad = api.post("/pipelines/preview", json=body | {"table_mappings": [{**body["table_mappings"][0], "columns": [
        {"source_name": "SALARY", "target_type": "Nullable(Int32)"}]}]}).json()
    assert not bad["valid"]
    created = api.post("/pipelines", json=body)
    assert created.status_code == 201, created.text
    custom = created.json()
    api.post(f"/pipelines/{custom['id']}/start")
    view = f"replication.{custom['namespace']}__{schema}__staff"
    wait_for(lambda: len(rows(ch, view, "first_name")) == 3, message="custom pipeline snapshot")
    assert [r[0] for r in ch.query(f"DESCRIBE {view}").result_rows] == ["first_name", "salary_amount"]
    # Hidden key still applies deletes although ID is not visible.
    sql(conn, "DELETE FROM PEOPLE WHERE ID = 4", "ALTER TABLE PEOPLE ADD NICKNAME VARCHAR2(50)",
        "INSERT INTO PEOPLE (ID, NAME, SALARY, NICKNAME) VALUES (5, 'Eve', 1, 'e')")
    wait_for(lambda: sorted(r[0] for r in rows(ch, view, "first_name")) == ["Alice", "Charlie", "Eve"], message="custom deletes")
    # Explicit projection: the new column is not selected automatically.
    assert "NICKNAME" not in [r[0] for r in ch.query(f"DESCRIBE {view}").result_rows]
    wait_for(lambda: ch.query(f"SELECT NICKNAME FROM {pipeline['view']} WHERE ID = 5").result_rows == [("e",)],
             message="default projection picks up the new column")


def test_consumer_crash_and_replay_keep_logical_state(ora, ch, pipeline):
    schema, conn = ora
    compose("kill", "consumer")  # crash: no graceful flush or commit
    sql(conn, "UPDATE PEOPLE SET SALARY = SALARY + 1 WHERE ID = 1")
    compose("start", "consumer")
    wait_for(lambda: ch.query(f"SELECT SALARY FROM {pipeline['view']} WHERE ID = 1").result_rows[0][0] == 8001,
             message="change applied after crash")
    before = rows(ch, pipeline["view"], "ID")
    topic = f"{pipeline['namespace']}.{schema}.PEOPLE"
    compose("stop", "consumer")
    compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
            "--group", ENV.get("KAFKA_CONSUMER_GROUP", "clickhouse-replication"), "--reset-offsets", "--to-earliest",
            "--topic", topic, "--execute")
    compose("start", "consumer")
    time.sleep(20)
    assert rows(ch, pipeline["view"], "ID") == before  # full replay, identical logical state


def test_clickhouse_outage_does_not_lose_data(ora, ch, pipeline):
    _, conn = ora
    compose("stop", "clickhouse")
    try:
        sql(conn, "INSERT INTO PEOPLE (ID, NAME, SALARY) VALUES (6, 'Frank', 100)")
        time.sleep(15)
    finally:
        compose("start", "clickhouse")
    wait_for(lambda: ch.query(f"SELECT NAME FROM {pipeline['view']} WHERE ID = 6").result_rows == [("Frank",)],
             timeout=240, message="row after ClickHouse recovery")


def test_rebalance_during_processing(ora, ch, pipeline):
    _, conn = ora
    compose("up", "-d", "--scale", "consumer=2", "--no-recreate", "consumer")
    sql(conn, "BEGIN FOR i IN 1000..1499 LOOP INSERT INTO PEOPLE (ID, NAME, SALARY) VALUES (i, 'bulk', i); END LOOP; END;")
    compose("up", "-d", "--scale", "consumer=1", "--no-recreate", "consumer")
    wait_for(lambda: ch.query(f"SELECT count() FROM {pipeline['view']} WHERE ID >= 1000").result_rows[0][0] == 500,
             message="bulk rows after rebalance")


def test_unsupported_schema_change_blocks_only_that_table(api, ora, pipeline):
    _, conn = ora
    sql(conn, "ALTER TABLE PEOPLE ADD REQUIRED NUMBER(1) DEFAULT 0 NOT NULL")
    table = wait_for(lambda: next((t for t in api.get(f"/pipelines/{pipeline['id']}/tables").json() if t["status"] == "blocked"), None),
                     message="blocked table")
    assert "NOT NULL" in table["status_reason"]
    errors = api.get(f"/pipelines/{pipeline['id']}/errors").json()
    assert any(e["kind"] == "schema_change_blocked" for e in errors["items"])
    status = api.get(f"/pipelines/{pipeline['id']}/status").json()
    assert status["replication_status"] in ("blocked", "partial")


def test_new_table_in_schema_mode_is_backfilled(api, ora, ch, pipeline):
    schema, conn = ora
    sql(conn, "CREATE TABLE LATE_TABLE (K NUMBER(5,0) PRIMARY KEY, V VARCHAR2(10))",
        "ALTER TABLE LATE_TABLE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
        "INSERT INTO LATE_TABLE VALUES (1, 'old')")
    api.post(f"/pipelines/{pipeline['id']}/start")  # idempotent; also triggers immediate discovery
    view = f"replication.{pipeline['namespace']}__{schema}__LATE_TABLE"
    wait_for(lambda: rows(ch, view, "K") == [(1, "old")], timeout=240, message="backfilled historical row")
    sql(conn, "INSERT INTO LATE_TABLE VALUES (2, 'new')")
    wait_for(lambda: rows(ch, view, "K") == [(1, "old"), (2, "new")], message="CDC on the new table")


def test_dashboard_and_metrics_are_masked_and_real(api, pipeline):
    overview = api.get("/dashboard/overview").json()
    assert all(s["password"] == "********" for s in overview["items"])
    metrics = api.get(f"/pipelines/{pipeline['id']}/metrics").json()
    assert metrics["events_applied"] > 0 and metrics["last_insert_at"] is not None
    assert ENV["CLICKHOUSE_PASSWORD"] not in str(overview) and CDC_PASSWORD not in str(overview)
    assert not any(CDC_PASSWORD in p.read_text(errors="ignore") for p in (ROOT / "logs").glob("*.log"))
