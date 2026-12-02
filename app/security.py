"""API key authentication, tenant resolution and credential encryption.

CLI: python -m app.security create-key <tenant-name>   (prints a new API key once)
"""

import hashlib
import secrets
import sys
import uuid

from cryptography.fernet import Fernet
from fastapi import Depends, Header, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.database import get_db, new_session
from app.models import ApiKey, Tenant

DEFAULT_TENANT = "default"


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def encrypt(value: str) -> str:
    return Fernet(get_settings().encryption_key.get_secret_value().encode()).encrypt(value.encode()).decode()


def decrypt(token: str) -> str:
    return Fernet(get_settings().encryption_key.get_secret_value().encode()).decrypt(token.encode()).decode()


def create_api_key(session: Session, tenant_name: str, key: str | None = None) -> str:
    tenant = session.scalar(select(Tenant).where(Tenant.name == tenant_name))
    if tenant is None:
        tenant = Tenant(name=tenant_name)
        session.add(tenant)
        session.flush()
    key = key or secrets.token_urlsafe(32)
    if session.scalar(select(ApiKey).where(ApiKey.key_hash == hash_key(key))) is None:
        session.add(ApiKey(tenant_id=tenant.id, key_hash=hash_key(key)))
    session.commit()
    return key


def bootstrap_default_key() -> None:
    """Register API_KEY from the environment for the default tenant (idempotent)."""
    with new_session() as session:
        create_api_key(session, DEFAULT_TENANT, get_settings().api_key.get_secret_value())


def current_tenant(x_api_key: str | None = Header(default=None), db: Session = Depends(get_db)) -> uuid.UUID:
    if not x_api_key:
        raise HTTPException(401, "Missing X-API-Key header")
    tenant_id = db.scalar(select(ApiKey.tenant_id).where(ApiKey.key_hash == hash_key(x_api_key)))
    if tenant_id is None:
        raise HTTPException(401, "Invalid API key")
    return tenant_id


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "create-key":
        sys.exit("usage: python -m app.security create-key <tenant-name>")
    with new_session() as s:
        print(create_api_key(s, sys.argv[2]))
