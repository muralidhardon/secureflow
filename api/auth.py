"""JWT auth + RBAC for the SecureFlow API (Section 6.6 of the spec).

A tiny local user store with two roles -- `viewer` (read gold tables) and
`admin` (trigger pipeline runs, view raw audit logs) -- backed by bcrypt
password hashes. This is a demo-scale user store (in-memory, seeded from
env vars); a real deployment would back this with a proper identity
provider, not hardcoded users.

Uses `bcrypt` directly rather than `passlib`'s CryptContext: passlib 1.7.4
(the latest release) doesn't recognize bcrypt>=4.1's API and raises at hash
time, and passlib itself has had no release addressing it. bcrypt on its
own has no such issue.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Literal

import bcrypt
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from pydantic import BaseModel

from api.config import settings

Role = Literal["viewer", "admin"]

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")


class User(BaseModel):
    username: str
    role: Role


def _hash_password(plain: str) -> str:
    return bcrypt.hashpw(plain.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")


def _verify_password(plain: str, hashed: str) -> bool:
    return bcrypt.checkpw(plain.encode("utf-8"), hashed.encode("utf-8"))


# Seeded from env so a real deployment isn't stuck with the documented
# defaults; documented in README / .env.example as "change before any
# non-local use".
_USER_STORE: dict[str, dict] = {
    "admin": {
        "password_hash": _hash_password(os.environ.get("SECUREFLOW_ADMIN_PASSWORD", "admin_change_me")),
        "role": "admin",
    },
    "viewer": {
        "password_hash": _hash_password(os.environ.get("SECUREFLOW_VIEWER_PASSWORD", "viewer_change_me")),
        "role": "viewer",
    },
}


def authenticate_user(username: str, password: str) -> User | None:
    record = _USER_STORE.get(username)
    if not record or not _verify_password(password, record["password_hash"]):
        return None
    return User(username=username, role=record["role"])


def create_access_token(user: User) -> str:
    expire = datetime.now(timezone.utc) + timedelta(minutes=settings.jwt_expire_minutes)
    payload = {"sub": user.username, "role": user.role, "exp": expire}
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


async def get_current_user(token: str = Depends(oauth2_scheme)) -> User:
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, settings.jwt_secret, algorithms=[settings.jwt_algorithm])
        username = payload.get("sub")
        role = payload.get("role")
        if username is None or role is None:
            raise credentials_exception
    except JWTError as exc:
        raise credentials_exception from exc
    return User(username=username, role=role)


def require_role(*allowed_roles: Role):
    async def _check(user: User = Depends(get_current_user)) -> User:
        if user.role not in allowed_roles:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Role '{user.role}' is not permitted to perform this action",
            )
        return user

    return _check
