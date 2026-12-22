"""PostgreSQL-backed same-origin sessions and account management."""
from datetime import timedelta
from hashlib import sha256
from secrets import token_urlsafe
from threading import BoundedSemaphore
from typing import Annotated, Literal
from unicodedata import normalize
from uuid import UUID, uuid4

from argon2 import PasswordHasher
from argon2.exceptions import VerificationError
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, SecretStr, Field, field_validator
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert

from agent_platform.storage.schema import auth_limits, sessions, users

router = APIRouter()
hasher = PasswordHasher()
hash_slots = BoundedSemaphore(4)
dummy_hash = hasher.hash(token_urlsafe())
COOKIE = "agent_session"


class Credentials(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(max_length=128)
    password: SecretStr = Field(min_length=8, max_length=128)

    @field_validator("username")
    @classmethod
    def canonical(cls, value: str) -> str:
        name = normalize("NFKC", value.strip()).casefold()
        if not 3 <= len(name) <= 64 or not all(c.isalnum() or c in "._-" for c in name):
            raise ValueError("invalid username")
        return name

    @field_validator("password")
    @classmethod
    def valid_utf8(cls, password: SecretStr) -> SecretStr:
        password.get_secret_value().encode()
        return password


class User(BaseModel):
    id: UUID
    username: str
    role: Literal["user", "admin"]


async def csrf(request: Request):
    # A custom header forces a browser CORS preflight. Never enable cross-origin writes.
    if request.method not in ("GET", "HEAD", "OPTIONS") and (
        request.headers.get("x-csrf-protection") != "1"
        or request.headers.get("sec-fetch-site") in ("cross-site", "same-site")
    ):
        raise HTTPException(403, "same-origin request required")


def digest(request: Request) -> str:
    return sha256(request.cookies.get(COOKIE, "").encode()).hexdigest()


def current_user(request: Request) -> User:
    with request.app.state.run_store.engine.connect() as conn:
        row = conn.execute(
            select(users.c.id, users.c.username, users.c.role).join(sessions).where(
                sessions.c.digest == digest(request), users.c.active,
                sessions.c.expires_at > func.clock_timestamp(),
            )
        ).mappings().one_or_none()
    if not row:
        raise HTTPException(401, "login required")
    return User.model_validate(row)


CurrentUser = Annotated[User, Depends(current_user)]


def require_admin(user: CurrentUser) -> User:
    if user.role != "admin":
        raise HTTPException(403, "administrator required")
    return user


Admin = Annotated[User, Depends(require_admin)]


def throttle(request: Request, name: str):
    addr = request.client.host if request.client else "unknown"
    with request.app.state.run_store.engine.begin() as conn:
        now = conn.scalar(select(func.clock_timestamp()))
        conn.execute(delete(auth_limits).where(auth_limits.c.expires_at <= now))
        conn.execute(delete(sessions).where(sessions.c.expires_at <= now))
        for bucket, limit in ((f"address/{addr}", 60), (f"name/{name}", 10)):
            hits = conn.scalar(insert(auth_limits).values(
                bucket=bucket, hits=1, expires_at=now + timedelta(minutes=1)
            ).on_conflict_do_update(
                index_elements=[auth_limits.c.bucket], set_={"hits": auth_limits.c.hits + 1}
            ).returning(auth_limits.c.hits))
            if hits > limit:
                raise HTTPException(429, "too many attempts")


def create_user(conn, credentials: Credentials, role: Literal["admin", "user"]) -> User:
    with hash_slots:
        password_hash = hasher.hash(credentials.password.get_secret_value())
    row = conn.execute(insert(users).values(
        id=uuid4(), username=credentials.username, role=role, password_hash=password_hash
    ).on_conflict_do_nothing().returning(
        users.c.id, users.c.username, users.c.role
    )).mappings().one_or_none()
    if not row:
        raise HTTPException(409, "username unavailable")
    return User.model_validate(row)


def issue(conn, request: Request, response: Response, user: User) -> User:
    config = request.app.state.event_settings
    token = token_urlsafe(32)
    conn.execute(delete(sessions).where(sessions.c.digest == digest(request)))
    conn.execute(insert(sessions).values(
        digest=sha256(token.encode()).hexdigest(), user_id=user.id,
        expires_at=func.clock_timestamp() + timedelta(seconds=config.session_seconds)
    ))
    response.set_cookie(COOKIE, token, max_age=config.session_seconds, httponly=True,
                        secure=config.cookie_secure, samesite="strict")
    response.headers["Cache-Control"] = "no-store"
    return user


@router.post("/auth/register", status_code=201)
def register(credentials: Credentials, request: Request, response: Response) -> User:
    throttle(request, credentials.username)
    with request.app.state.run_store.engine.begin() as conn:
        return issue(conn, request, response, create_user(conn, credentials, "user"))


@router.post("/auth/login")
def login(credentials: Credentials, request: Request, response: Response) -> User:
    throttle(request, credentials.username)
    with request.app.state.run_store.engine.begin() as conn:
        row = conn.execute(select(users).where(
            users.c.username == credentials.username
        ).with_for_update()).mappings().one_or_none()
        with hash_slots:
            try:
                hasher.verify(row["password_hash"] if row else dummy_hash,
                              credentials.password.get_secret_value())
            except VerificationError:
                raise HTTPException(401, "invalid credentials") from None
        if not row or not row["active"]:
            raise HTTPException(401, "invalid credentials")
        return issue(conn, request, response, User.model_validate(row))


@router.get("/auth/me")
def me(user: CurrentUser) -> User:
    return user


@router.post("/auth/logout", status_code=204)
def logout(request: Request, response: Response):
    with request.app.state.run_store.engine.begin() as conn:
        conn.execute(delete(sessions).where(sessions.c.digest == digest(request)))
    response.delete_cookie(COOKIE, secure=request.app.state.event_settings.cookie_secure,
                           httponly=True, samesite="strict")


class AccountStatus(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    active: bool


@router.patch("/admin/users/{user_id}", status_code=204)
def change_status(user_id: UUID, status: AccountStatus, admin: Admin, request: Request):
    if user_id == admin.id:
        raise HTTPException(409, "cannot change own status")
    with request.app.state.run_store.engine.begin() as conn:
        if not conn.execute(update(users).where(users.c.id == user_id).values(active=status.active)).rowcount:
            raise HTTPException(404, "user not found")
        if not status.active:
            conn.execute(delete(sessions).where(sessions.c.user_id == user_id))
