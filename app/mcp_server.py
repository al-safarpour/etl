"""MCP server that runs read-only SQL on ClickHouse, behind HS256 JWT bearer auth.

Run:        python -m app.mcp_server                      (streamable HTTP on :8000/mcp)
Mint token: python -m app.mcp_server token --sub alice --days 30
"""

import argparse
import json
import time
from functools import lru_cache

import jwt
from mcp.server.auth.provider import AccessToken
from mcp.server.auth.settings import AuthSettings
from clickhouse_connect.driver.exceptions import ClickHouseError
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from app.config import get_settings
from app.connectors import clickhouse
from app.schema_management.ddl import literal, quote

ISSUER = "etl-pipeline-manager"


def _secret() -> str:
    secret = get_settings().mcp_jwt_secret
    if secret is None or len(secret.get_secret_value()) < 32:
        raise SystemExit("MCP_JWT_SECRET must be set to at least 32 characters")
    return secret.get_secret_value()


def mint_token(subject: str, days: float) -> str:
    now = int(time.time())
    claims = {"sub": subject, "iss": ISSUER, "aud": get_settings().mcp_jwt_audience,
              "iat": now, "exp": now + int(days * 86400)}
    return jwt.encode(claims, _secret(), algorithm="HS256")


class JwtVerifier:
    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            claims = jwt.decode(
                token, _secret(), algorithms=["HS256"],  # pinned: never trust the token's own alg
                audience=get_settings().mcp_jwt_audience, issuer=ISSUER,
                options={"require": ["exp", "sub", "aud", "iss"]},
            )
        except jwt.InvalidTokenError:
            return None
        return AccessToken(token=token, client_id=claims["sub"], scopes=[],
                           expires_at=claims["exp"], subject=claims["sub"])


def sync_readonly_user() -> None:
    """Create/update the read-only account from .env, as the admin user. Idempotent, runs on every start."""
    s = get_settings()
    if s.clickhouse_readonly_password is None:
        raise SystemExit("CLICKHOUSE_READONLY_PASSWORD must be set")
    user = quote(s.clickhouse_readonly_user)
    admin = clickhouse.new_client()
    # OR REPLACE also applies a changed password/limits; it drops grants, so they are re-granted below.
    admin.command(
        f"CREATE USER OR REPLACE {user} IDENTIFIED WITH sha256_password BY "
        f"{literal(s.clickhouse_readonly_password.get_secret_value())} "
        "SETTINGS readonly = 1 CONST, max_execution_time = 30, max_result_rows = 100000, "
        "result_overflow_mode = 'break', max_memory_usage = 2000000000")
    admin.command(f"GRANT SELECT ON {quote(s.clickhouse_database)}.* TO {user}")
    admin.close()


@lru_cache
def _client():
    s = get_settings()
    if s.clickhouse_readonly_password is None:
        raise SystemExit("CLICKHOUSE_READONLY_PASSWORD must be set")
    return clickhouse.new_client(s.clickhouse_readonly_user, s.clickhouse_readonly_password.get_secret_value())


mcp = MCPServer(
    name="clickhouse-readonly",
    instructions=f"Run read-only SQL against the ClickHouse '{get_settings().clickhouse_database}' database.",
    token_verifier=JwtVerifier(),
    auth=AuthSettings(issuer_url=f"http://{ISSUER}", resource_server_url=None),
)


@mcp.tool()
def query(sql: str) -> dict:
    """Run one read-only SQL query on ClickHouse and return its columns and rows.

    The ClickHouse account is read-only: INSERT/ALTER/DROP etc. are rejected by the server.
    """
    s = get_settings()
    # JSON output keeps every ClickHouse type (dates, decimals, UInt64) JSON-safe.
    try:
        raw = _client().raw_query(sql, fmt="JSONCompact")
    except ClickHouseError as exc:
        raise ToolError(str(exc)[:2000]) from exc  # let the caller see why the SQL failed
    result = json.loads(raw)
    rows = result["data"]
    return {
        "columns": [c["name"] for c in result["meta"]],
        "types": [c["type"] for c in result["meta"]],
        "rows": rows[: s.mcp_max_rows],
        "truncated": len(rows) > s.mcp_max_rows,
    }


@mcp.tool()
def list_tables() -> list[str]:
    """List the tables in the replication database."""
    return [r[0] for r in _client().query(
        "SELECT name FROM system.tables WHERE database = {db:String} ORDER BY name",
        parameters={"db": get_settings().clickhouse_database}).result_rows]


@mcp.tool()
def describe_table(table: str) -> list[dict]:
    """Return the columns of one table in the replication database: name, type, comment, and key flags."""
    rows = _client().query(
        "SELECT name, type, comment, is_in_primary_key, is_in_sorting_key FROM system.columns "
        "WHERE database = {db:String} AND table = {t:String} ORDER BY position",
        parameters={"db": get_settings().clickhouse_database, "t": table}).named_results()
    columns = [{**r, "is_in_primary_key": bool(r["is_in_primary_key"]),
                "is_in_sorting_key": bool(r["is_in_sorting_key"])} for r in rows]
    if not columns:
        raise ToolError(f"Table {table!r} not found; use list_tables to see the available tables")
    return columns


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd")
    tok = sub.add_parser("token", help="print a signed bearer token")
    tok.add_argument("--sub", required=True, help="who the token is for")
    tok.add_argument("--days", type=float, default=30)
    args = parser.parse_args()
    if args.cmd == "token":
        print(mint_token(args.sub, args.days))
        return
    _secret()  # fail fast on a missing secret
    sync_readonly_user()
    _client()
    mcp.run("streamable-http", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
