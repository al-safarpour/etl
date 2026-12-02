"""Oracle connectivity, connection-mode discovery, prerequisite checks and eligible-object discovery.

Only user/application objects are ever returned: owners must have ALL_USERS.ORACLE_MAINTAINED = 'N'
and must not be in NATIVE_SCHEMAS. The same functions back the API, previews, connector filters and
dynamic discovery, so there is one eligibility rule.
"""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

import oracledb

from app.errors import ApiError
from app.schema_management.type_mapping import TableSchema, normalize_column

logger = logging.getLogger(__name__)

# Secondary safety net on top of ORACLE_MAINTAINED; never the only filter.
NATIVE_SCHEMAS = frozenset({
    "SYS", "SYSTEM", "XDB", "MDSYS", "CTXSYS", "ORDSYS", "ORDDATA", "ORDPLUGINS", "WMSYS", "DBSNMP", "AUDSYS",
    "OUTLN", "APPQOSSYS", "DBSFWUSER", "GSMADMIN_INTERNAL", "LBACSYS", "OJVMSYS", "OLAPSYS", "DVSYS", "DVF",
    "REMOTE_SCHEDULER_AGENT", "SYSBACKUP", "SYSDG", "SYSKM", "SYSRAC", "SYS$UMF", "GGSYS", "ANONYMOUS",
    "XS$NULL", "GSMCATUSER", "GSMUSER", "GSMROOTUSER", "MDDATA", "SI_INFORMTN_SCHEMA", "DIP", "ORACLE_OCM",
    "APEX_PUBLIC_USER", "FLOWS_FILES", "PDBADMIN", "LOGSTDBY_ADMINISTRATOR", "DGPDB_INT", "BAASSYS",
})

ELIGIBLE_TABLE_SQL = """
    t.TEMPORARY = 'N' AND t.NESTED = 'NO' AND t.SECONDARY = 'N' AND t.DROPPED = 'NO'
    AND t.TABLE_NAME NOT LIKE 'BIN$%'
    AND (t.IOT_TYPE IS NULL OR t.IOT_TYPE = 'IOT')
    AND NOT EXISTS (SELECT 1 FROM ALL_EXTERNAL_TABLES e WHERE e.OWNER = t.OWNER AND e.TABLE_NAME = t.TABLE_NAME)
    AND NOT EXISTS (SELECT 1 FROM ALL_MVIEWS m WHERE m.OWNER = t.OWNER AND m.CONTAINER_NAME = t.TABLE_NAME)
    AND NOT EXISTS (SELECT 1 FROM ALL_MVIEW_LOGS l WHERE l.LOG_OWNER = t.OWNER AND l.LOG_TABLE = t.TABLE_NAME)
    AND NOT EXISTS (SELECT 1 FROM ALL_QUEUE_TABLES q WHERE q.OWNER = t.OWNER AND q.QUEUE_TABLE = t.TABLE_NAME)
"""

ELIGIBLE_OWNER_SQL = "u.ORACLE_MAINTAINED = 'N' AND u.USERNAME <> USER"


@dataclass
class OracleTarget:
    host: str
    port: int
    service: str
    user: str
    password: str


@dataclass
class SourceInspection:
    connection_info: dict
    checks: list[dict] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(c["status"] != "error" for c in self.checks)


def _error_text(exc: Exception) -> str:
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


@contextmanager
def connect(target: OracleTarget) -> Iterator[oracledb.Connection]:
    try:
        conn = oracledb.connect(
            user=target.user, password=target.password, host=target.host, port=target.port,
            service_name=target.service, tcp_connect_timeout=10,
        )
    except oracledb.Error as exc:
        raise ApiError(503, f"Oracle connection to {target.host}:{target.port}/{target.service} failed: {_error_text(exc)}") from exc
    try:
        conn.call_timeout = 60_000
        yield conn
    finally:
        conn.close()


def _privileges(conn: oracledb.Connection) -> set[str]:
    with conn.cursor() as cur:
        cur.execute("SELECT PRIVILEGE FROM SESSION_PRIVS")
        return {row[0] for row in cur}


def inspect_source(target: OracleTarget) -> SourceInspection:
    """Resolve the internal connection mode (non-CDB or PDB + CDB root service) and check prerequisites."""
    with connect(target) as conn, conn.cursor() as cur:
        cur.execute("SELECT SYS_CONTEXT('USERENV', 'CON_NAME'), SYS_CONTEXT('USERENV', 'DB_DOMAIN') FROM DUAL")
        con_name, domain = cur.fetchone()
        try:
            cur.execute("SELECT NAME, CDB, LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE")
        except oracledb.Error as exc:
            raise ApiError(422, f"Cannot read V$DATABASE ({_error_text(exc)}); grant SELECT ON V_$DATABASE to the CDC user") from exc
        db_name, cdb, log_mode, supp_min, supp_all = cur.fetchone()
        cur.execute("SELECT VERSION_FULL FROM PRODUCT_COMPONENT_VERSION WHERE ROWNUM = 1")
        version = cur.fetchone()[0]
        try:
            cur.execute("SELECT COUNT(*) FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'Y'")
        except oracledb.Error as exc:
            raise ApiError(422, "ALL_USERS.ORACLE_MAINTAINED is unavailable; native schemas cannot be excluded safely") from exc
        local_privs = _privileges(conn)

    checks = [
        _check("archivelog", log_mode == "ARCHIVELOG", "Database must run in ARCHIVELOG mode", f"log_mode={log_mode}"),
        _check("supplemental_logging_min", supp_min in ("YES", "IMPLICIT"),
               "Run ALTER DATABASE ADD SUPPLEMENTAL LOG DATA as an administrator", f"supplemental_log_data_min={supp_min}"),
        _check("select_any_table", "SELECT ANY TABLE" in local_privs, "CDC user needs SELECT ANY TABLE (or per-table SELECT)",
               level="warning"),
        _check("flashback_any_table", "FLASHBACK ANY TABLE" in local_privs, "CDC user needs FLASHBACK ANY TABLE for snapshots",
               level="warning"),
    ]
    info = {"version": version, "supplemental_log_all": supp_all == "YES"}

    if cdb == "NO":
        info |= {"mode": "non_cdb", "root_service": target.service, "dbname": db_name}
        root_privs = local_privs
    elif con_name == "CDB$ROOT":
        raise ApiError(422, "db_name points at the CDB root; register the PDB service that contains the application tables")
    else:
        # Debezium mines from the CDB root, using database.dbname as its service name.
        info |= {"mode": "pdb", "pdb_name": con_name, "cdb_name": db_name}
        candidates = [db_name] + ([f"{db_name}.{domain}"] if domain else [])
        root_privs = None
        for service in candidates:
            try:
                with connect(OracleTarget(target.host, target.port, service, target.user, target.password)) as root:
                    root_privs = _privileges(root)
                    info["root_service"] = service
                    break
            except ApiError as exc:
                last_error = exc.detail
        if root_privs is None:
            raise ApiError(
                422,
                f"Connected to PDB {con_name}, but the CDB root service ({' or '.join(candidates)}) is not reachable with "
                f"the same credentials ({last_error}). Debezium LogMiner requires a common user (C##...) with "
                "CREATE SESSION and SET CONTAINER granted CONTAINER=ALL, and the root service registered with the listener.",
            )
    checks += [
        _check("logmining", "LOGMINING" in root_privs, "Grant LOGMINING to the CDC user (CONTAINER=ALL for CDB)"),
        _check("select_any_transaction", "SELECT ANY TRANSACTION" in root_privs, "Grant SELECT ANY TRANSACTION to the CDC user"),
    ]
    return SourceInspection(info, checks)


def _check(name: str, passed: bool, hint: str, observed: str | None = None, level: str = "error") -> dict:
    return {"name": name, "status": "ok" if passed else level, "message": None if passed else hint, "observed": observed}


def _owner_binds(owners: list[str]) -> tuple[str, dict]:
    names = [f"o{i}" for i in range(len(owners))]
    return ",".join(f":{n}" for n in names), dict(zip(names, owners))


def list_schemas(conn: oracledb.Connection) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            f"""SELECT u.USERNAME, COUNT(*) FROM ALL_USERS u JOIN ALL_TABLES t ON t.OWNER = u.USERNAME
                WHERE {ELIGIBLE_OWNER_SQL} AND {ELIGIBLE_TABLE_SQL}
                GROUP BY u.USERNAME ORDER BY u.USERNAME"""
        )
        return [{"name": owner, "table_count": count} for owner, count in cur if owner not in NATIVE_SCHEMAS]


def eligible_schema_names(conn: oracledb.Connection) -> list[str]:
    return [s["name"] for s in list_schemas(conn)]


def list_tables(conn: oracledb.Connection, schema: str, search: str | None, limit: int, offset: int) -> tuple[list[dict], int]:
    if schema in NATIVE_SCHEMAS:
        return [], 0
    where = f"""FROM ALL_TABLES t JOIN ALL_USERS u ON u.USERNAME = t.OWNER
                WHERE t.OWNER = :owner AND {ELIGIBLE_OWNER_SQL} AND {ELIGIBLE_TABLE_SQL}
                AND (:search IS NULL OR UPPER(t.TABLE_NAME) LIKE '%' || UPPER(:search) || '%')"""
    binds = {"owner": schema, "search": search or None}
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) {where}", binds)
        total = cur.fetchone()[0]
        cur.execute(
            f"""SELECT t.TABLE_NAME, t.NUM_ROWS,
                   (SELECT COUNT(*) FROM ALL_CONSTRAINTS k
                     WHERE k.OWNER = t.OWNER AND k.TABLE_NAME = t.TABLE_NAME AND k.CONSTRAINT_TYPE = 'P')
                {where} ORDER BY t.TABLE_NAME OFFSET :off ROWS FETCH NEXT :lim ROWS ONLY""",
            binds | {"off": offset, "lim": limit},
        )
        rows = [{"name": name, "estimated_rows": num_rows, "has_primary_key": bool(pk)} for name, num_rows, pk in cur]
    return rows, total


def load_tables(conn: oracledb.Connection, owners: list[str]) -> tuple[list[TableSchema], set[tuple[str, str]]]:
    """Eligible tables with columns and primary keys for the given owners, plus tables having
    table-level ALL COLUMNS supplemental logging."""
    owners = [o for o in owners if o not in NATIVE_SCHEMAS]
    if not owners:
        return [], set()
    in_list, binds = _owner_binds(owners)
    tables: dict[tuple[str, str], TableSchema] = {}
    with conn.cursor() as cur:
        cur.execute(
            f"""SELECT t.OWNER, t.TABLE_NAME FROM ALL_TABLES t JOIN ALL_USERS u ON u.USERNAME = t.OWNER
                WHERE t.OWNER IN ({in_list}) AND {ELIGIBLE_OWNER_SQL} AND {ELIGIBLE_TABLE_SQL}
                ORDER BY t.OWNER, t.TABLE_NAME""",
            binds,
        )
        for owner, name in cur:
            tables[(owner, name)] = TableSchema(owner, name, [])
        cur.execute(
            f"""SELECT OWNER, TABLE_NAME, COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE, CHAR_LENGTH, DATA_LENGTH,
                       NULLABLE, COLUMN_ID, VIRTUAL_COLUMN
                FROM ALL_TAB_COLS WHERE OWNER IN ({in_list}) AND HIDDEN_COLUMN = 'NO' AND COLUMN_ID IS NOT NULL
                ORDER BY OWNER, TABLE_NAME, COLUMN_ID""",
            binds,
        )
        for owner, tname, col, dtype, prec, scale, char_len, data_len, nullable, pos, virtual in cur:
            if (t := tables.get((owner, tname))) is not None:
                t.columns.append(normalize_column(
                    col, dtype, prec, scale, char_len or data_len, nullable == "Y", pos, virtual == "YES"
                ))
        cur.execute(
            f"""SELECT cc.OWNER, cc.TABLE_NAME, cc.COLUMN_NAME FROM ALL_CONSTRAINTS k
                JOIN ALL_CONS_COLUMNS cc ON cc.OWNER = k.OWNER AND cc.CONSTRAINT_NAME = k.CONSTRAINT_NAME
                WHERE k.CONSTRAINT_TYPE = 'P' AND k.OWNER IN ({in_list})
                ORDER BY cc.OWNER, cc.TABLE_NAME, cc.POSITION""",
            binds,
        )
        for owner, tname, col in cur:
            if (t := tables.get((owner, tname))) is not None:
                t.primary_keys.append(col)
        cur.execute(
            f"""SELECT OWNER, TABLE_NAME FROM ALL_LOG_GROUPS
                WHERE OWNER IN ({in_list}) AND LOG_GROUP_TYPE = 'ALL COLUMN LOGGING'""",
            binds,
        )
        logged = {(o, t) for o, t in cur}
    return list(tables.values()), logged
