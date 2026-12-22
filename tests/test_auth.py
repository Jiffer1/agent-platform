from uuid import uuid4
from unittest.mock import AsyncMock

from sqlalchemy import delete, func, select, update

from agent_platform.api import main
from agent_platform.api.auth import COOKIE, Credentials, create_user
from agent_platform.contracts import RunInput
from agent_platform.storage import PostgresRunStore
from agent_platform.storage.schema import users, sessions
from test_run_api import client, submit
from test_storage import engine


ACCOUNT = {"username": "Tester", "password": "passphrase"}


def test_sessions_and_csrf(client, engine):
    me = client.get("/auth/me").json()
    assert me["username"] == "tester" and me["role"] == "user"
    assert "httponly" in str(next(iter(client.cookies.jar))._rest).lower()
    with engine.connect() as conn:
        assert conn.scalar(select(users.c.password_hash)).startswith("$argon2id$")
        assert conn.scalar(select(sessions.c.digest)) != client.cookies[COOKIE]
    assert client.post("/auth/register", json=ACCOUNT).status_code == 409
    forged = client.post("/auth/register", json={**ACCOUNT, "role": "admin"})
    assert forged.status_code == 422 and "passphrase" not in forged.text
    del client.headers["X-CSRF-Protection"]
    assert client.post("/runs", json={"task": "echo"}).status_code == 403
    assert client.post("/auth/login", json=ACCOUNT).status_code == 403
    client.headers["X-CSRF-Protection"] = "1"
    old = client.cookies[COOKIE]
    assert client.post("/auth/logout").status_code == 204
    client.cookies.set(COOKIE, old)
    assert client.get("/auth/me").status_code == 401
    client.cookies.clear()
    wrong = client.post("/auth/login", json={**ACCOUNT, "password": "notcorrect"})
    assert wrong.status_code == 401 and "notcorrect" not in wrong.text
    assert client.post("/auth/login", json=ACCOUNT).json() == me
    assert client.cookies[COOKIE] != old
    with engine.begin() as conn:
        conn.execute(update(sessions).values(expires_at=func.clock_timestamp()))
    assert client.get("/auth/me").status_code == 401
    assert client.post("/runs", json={"task": "echo"}).status_code == 401


def test_ownership_and_account_status(client, engine):
    run_id = submit(client)
    owner = client.get("/auth/me").json()["id"]
    assert client.get(f"/runs/{run_id}").json()["user_id"] == owner
    legacy = PostgresRunStore(engine).create(RunInput(task="echo"))
    assert client.get(f"/runs/{legacy.id}").status_code == 404
    assert client.patch(f"/admin/users/{owner}", json={"active": False}).status_code == 403
    token = client.cookies[COOKIE]
    client.cookies.clear()
    with engine.begin() as conn:
        admin = {**ACCOUNT, "username": "supervisor"}
        create_user(conn, Credentials(**admin), "admin")
    assert client.post("/auth/login", json=admin).status_code == 200
    assert client.get(f"/runs/{run_id}").status_code == 404
    assert client.get(f"/runs/{run_id}/events").status_code == 404
    headers = {"Idempotency-Key": str(uuid4())}
    assert client.post(f"/runs/{run_id}/retry", headers=headers).status_code == 404
    assert client.patch(f"/admin/users/{owner}", json={"active": False}).status_code == 204
    assert client.post("/auth/login", json=ACCOUNT).status_code == 401
    assert client.patch(f"/admin/users/{owner}", json={"active": True}).status_code == 204
    client.cookies.clear()
    client.cookies.set(COOKIE, token)
    assert client.get("/auth/me").status_code == 401


def test_throttle(client):
    for _ in range(9):
        failed = client.post("/auth/login", json={**ACCOUNT, "password": "badpassword"})
        assert failed.status_code == 401
    assert client.post("/auth/login", json=ACCOUNT).status_code == 429


def test_sse_revocation(client, engine, monkeypatch):
    async def stream(*args):
        yield "first"
        with engine.begin() as conn:
            conn.execute(delete(sessions))
        yield "protected"

    monkeypatch.setattr(main, "reader_client", lambda settings: AsyncMock())
    monkeypatch.setattr(main, "read_events", stream)
    assert client.get(f"/runs/{submit(client)}/events").text == "first"
