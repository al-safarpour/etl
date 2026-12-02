import asyncio
import time

import jwt

from app import mcp_server
from app.config import get_settings

SECRET = "s" * 40


def _verify(token):
    return asyncio.run(mcp_server.JwtVerifier().verify_token(token))


def _token(**overrides):
    claims = {"sub": "t", "iss": mcp_server.ISSUER, "aud": "clickhouse-mcp", "exp": int(time.time()) + 60}
    return jwt.encode({**claims, **overrides}, overrides.pop("key", SECRET), algorithm="HS256")


def test_jwt_checks(monkeypatch):
    monkeypatch.setattr(mcp_server, "_secret", lambda: SECRET)
    assert _verify(mcp_server.mint_token("alice", 1)).client_id == "alice"
    assert _verify(_token(exp=int(time.time()) - 5)) is None              # expired
    assert _verify(_token(aud="other")) is None                           # wrong audience
    assert _verify(_token(iss="other")) is None                           # wrong issuer
    assert _verify(jwt.encode({"sub": "t"}, "x" * 40, algorithm="HS256")) is None  # wrong key
    assert _verify(jwt.encode({"sub": "t", "iss": mcp_server.ISSUER, "aud": "clickhouse-mcp",
                               "exp": int(time.time()) + 60}, None, algorithm="none")) is None  # alg=none
    assert get_settings().mcp_jwt_audience == "clickhouse-mcp"
