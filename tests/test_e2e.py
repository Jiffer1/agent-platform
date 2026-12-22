"""MVP acceptance tests across independent API, dispatcher and Worker processes."""
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from uuid import UUID, uuid4

import httpx
import pytest
from redis import Redis
from sqlalchemy import create_engine, select
from sqlalchemy.engine import make_url

from agent_platform.storage import PostgresRunStore
from agent_platform.storage.schema import outbox


ROOT = Path(__file__).resolve().parents[1]

# Fault injection lives in the test suite. Both scripts use the production
# Worker/dispatcher and storage implementations with real PostgreSQL and Redis.
INTERRUPTED_WORKER = """
from threading import Event
from time import sleep
from redis import Redis
from agent_platform.config import Settings
from agent_platform.storage import create_storage_engine, PostgresRunStore
from agent_platform.worker.consumer import Worker

class WaitingExecutor:
    def execute(self, input, attempt):
        sleep(60)

settings = Settings()
engine = create_storage_engine(settings)
redis = Redis.from_url(settings.redis_url)
Worker(PostgresRunStore(engine), redis, WaitingExecutor(), settings, "interrupted-worker").run_forever(Event())
"""

CRASHING_DISPATCHER = """
import os
from redis import Redis
from agent_platform.config import Settings
from agent_platform.storage import create_storage_engine, PostgresOutboxStore
from agent_platform.dispatcher.publisher import OutboxDispatcher

class CrashAfterPublish(PostgresOutboxStore):
    def mark_published(self, event_id, token):
        os._exit(77)

settings = Settings()
engine = create_storage_engine(settings)
redis = Redis.from_url(settings.redis_url)
OutboxDispatcher(CrashAfterPublish(engine), redis, settings.redis_stream, settings.lease_seconds).run_forever()
"""


def wait_for(check, description, timeout=20):
    """Wait for an observable condition, with a bound for failed processes."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.1)
    pytest.fail(f"Timed out waiting for {description}")


class Stack:
    def __init__(self, env, engine, redis, tmp_path):
        self.env = env
        self.engine = engine
        self.redis = redis
        self.stream = env["AGENT_REDIS_STREAM"]
        self.group = env["AGENT_REDIS_CONSUMER_GROUP"]
        self.tmp_path = tmp_path
        self.processes = {}
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.port = listener.getsockname()[1]
        self.client = httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=5)

    def start(self, name, *args, env_override=None):
        logfile = self.tmp_path / f"{name}.log"
        with logfile.open("ab") as output:
            process = subprocess.Popen(
                [sys.executable, *args], cwd=ROOT,
                env={**self.env, **(env_override or {})},
                stdout=output, stderr=subprocess.STDOUT,
            )
        self.processes[name] = process
        return process

    def stop(self, name):
        process = self.processes.pop(name)
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)

    def start_api(self):
        self.start(
            "api", "-m", "uvicorn", "agent_platform.api.main:app",
            "--host", "127.0.0.1", "--port", str(self.port),
        )

        def ready():
            try:
                response = self.client.get("/health")
                return response.status_code == 200 and response.json() == {"status": "ok"}
            except httpx.TransportError:
                return False

        wait_for(ready, "API health")

    def start_dispatcher(self, **kwargs):
        return self.start("dispatcher", "-m", "agent_platform.dispatcher", **kwargs)

    def start_worker(self, name="worker"):
        return self.start(name, "-m", "agent_platform.worker")

    def stop_all(self):
        for name in list(self.processes):
            self.stop(name)

    def submit(self, task, payload=None):
        response = self.client.post("/runs", json={"task": task, "payload": payload or {}})
        assert response.status_code == 202, response.text
        accepted = response.json()
        assert accepted["status"] == "queued"
        return accepted["id"]

    def get_run(self, run_id):
        response = self.client.get(f"/runs/{run_id}")
        assert response.status_code == 200, response.text
        return response.json()

    def wait_status(self, run_id, status):
        def matched():
            record = self.get_run(run_id)
            return record if record["status"] == status else None

        return wait_for(matched, f"Run {run_id} status {status}")

    def outbox_event(self, run_id):
        with self.engine.connect() as connection:
            return connection.execute(
                select(outbox).where(outbox.c.run_id == UUID(run_id))
            ).mappings().one()

    def close(self):
        try:
            self.stop_all()
        finally:
            self.client.close()


@pytest.fixture
def stack(tmp_path):
    database_url = os.getenv("AGENT_TEST_DATABASE_URL")
    redis_url = os.getenv("AGENT_TEST_REDIS_URL")
    if not database_url or not redis_url:
        pytest.skip("set AGENT_TEST_DATABASE_URL and AGENT_TEST_REDIS_URL for end-to-end tests")

    # Unique database per test: the real subprocess entry points use the
    # public schema, and no existing database or Redis keys are cleared.
    database_name = f"agent_e2e_{uuid4().hex}"
    env = {
        **os.environ,
        "AGENT_DATABASE_URL": make_url(database_url).set(database=database_name).render_as_string(
            hide_password=False
        ),
        "AGENT_REDIS_URL": redis_url,
        "AGENT_REDIS_STREAM": f"agent:e2e:{uuid4().hex}",
        "AGENT_REDIS_CONSUMER_GROUP": "e2e-workers",
        "AGENT_LEASE_SECONDS": "3",
        "AGENT_RETRY_DELAY_SECONDS": "3",
        "AGENT_MAX_ATTEMPTS": "3",
    }
    with ExitStack() as cleanup:
        admin = create_engine(database_url, isolation_level="AUTOCOMMIT")
        cleanup.callback(admin.dispose)
        redis = Redis.from_url(redis_url, socket_connect_timeout=3, decode_responses=True)
        cleanup.callback(redis.close)
        with admin.connect() as connection:
            connection.exec_driver_sql(f'CREATE DATABASE "{database_name}"')

        def drop_database():
            with admin.connect() as connection:
                connection.exec_driver_sql(f'DROP DATABASE "{database_name}"')

        cleanup.callback(drop_database)
        engine = create_engine(env["AGENT_DATABASE_URL"])
        cleanup.callback(engine.dispose)
        cleanup.callback(redis.delete, env["AGENT_REDIS_STREAM"])
        running = Stack(env, engine, redis, tmp_path)
        cleanup.callback(running.close)
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=ROOT, env=env, check=True, timeout=30,
        )
        yield running


def test_full_lifecycle_and_restart(stack):
    stack.start_api()
    assert stack.client.post("/runs", json={"task": "unknown"}).status_code == 422
    assert stack.client.get(f"/runs/{uuid4()}").status_code == 404

    echo_id = stack.submit("echo", {"message": "hello", "nested": [1, None, True]})
    queued = stack.get_run(echo_id)
    assert queued["status"] == "queued" and queued["started_at"] is None
    assert queued["finished_at"] is None

    stack.start_dispatcher()
    stack.start_worker()
    succeeded = stack.wait_status(echo_id, "succeeded")
    assert succeeded["result"] == queued["input"]["payload"]
    assert succeeded["error"] is None and succeeded["attempt"] == 1
    assert succeeded["created_at"] <= succeeded["started_at"] <= succeeded["finished_at"]

    fail_id = stack.submit("fail")
    failed = stack.wait_status(fail_id, "failed")
    assert failed["error"]["code"] == "task_failed"
    assert failed["result"] is None and failed["finished_at"] is not None

    retry_id = stack.submit("retry", {"retry": "ok"})
    retrying = stack.wait_status(retry_id, "retrying")
    assert retrying["attempt"] == 1 and retrying["error"]["code"] == "temporary_failure"
    retried = stack.wait_status(retry_id, "succeeded")
    assert retried["attempt"] == 2 and retried["result"] == {"retry": "ok"}

    blocked_id = stack.submit("block", {"resume": "ok"})
    blocked = stack.wait_status(blocked_id, "blocked")
    assert blocked["error"]["code"] == "external_condition"
    PostgresRunStore(stack.engine).resume(UUID(blocked_id))
    resumed = stack.wait_status(blocked_id, "succeeded")
    assert resumed["result"] == {"resume": "ok"} and resumed["attempt"] == 2

    stack.stop_all()
    stack.start_api()
    stack.start_dispatcher()
    stack.start_worker()
    for record in (succeeded, failed, retried, resumed):
        assert stack.get_run(record["id"]) == record


def test_interrupted_worker_and_manual_retry(stack):
    stack.start_api()
    stack.start_dispatcher()
    stack.start("worker", "-c", INTERRUPTED_WORKER)
    run_id = stack.submit("echo", {"retry": "after interruption"})
    running = stack.wait_status(run_id, "running")
    assert running["started_at"] is not None
    assert running["finished_at"] is None and running["result"] is None
    assert stack.get_run(run_id)["status"] == "running"

    # Terminating an actual process interrupts the execution and heartbeat.
    stack.stop("worker")
    stack.start_worker()
    failed = stack.wait_status(run_id, "failed")
    assert failed["error"]["code"] == "execution_uncertain"
    assert failed["attempt"] == 1 and failed["finished_at"] is not None

    header = {"Idempotency-Key": str(uuid4())}
    response = stack.client.post(f"/runs/{run_id}/retry", headers=header)
    assert response.status_code == 202
    child = response.json()
    assert child["id"] != run_id
    repeated = stack.client.post(f"/runs/{run_id}/retry", headers=header)
    assert repeated.status_code == 202 and repeated.json() == child
    succeeded = stack.wait_status(child["id"], "succeeded")
    assert succeeded["retry_of_run_id"] == run_id
    assert succeeded["input"] == failed["input"] and succeeded["attempt"] == 1
    assert succeeded["result"] == {"retry": "after interruption"}
    assert stack.get_run(run_id) == failed


def test_dispatcher_outage_crash_and_duplicate_delivery(stack):
    stack.start_api()
    run_id = stack.submit("echo", {"delivery": "once"})

    # Simulate Redis refusal for the real dispatcher process. A bound,
    # non-listening socket keeps the unavailable port reserved.
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        port = unavailable.getsockname()[1]
        stack.start_dispatcher(env_override={"AGENT_REDIS_URL": f"redis://127.0.0.1:{port}/0"})
        logfile = stack.tmp_path / "dispatcher.log"
        wait_for(
            lambda: "Redis publication failed" in logfile.read_text(errors="replace"),
            "Redis connection failure",
        )
        stack.stop("dispatcher")
    event = stack.outbox_event(run_id)
    assert event["published_at"] is None and event["claim_token"] is None
    assert stack.get_run(run_id)["status"] == "queued"
    assert stack.redis.xlen(stack.stream) == 0

    crash = stack.start("dispatcher", "-c", CRASHING_DISPATCHER)
    wait_for(lambda: crash.poll() is not None, "dispatcher crash after XADD")
    assert crash.returncode == 77
    stack.stop("dispatcher")
    assert stack.outbox_event(run_id)["published_at"] is None
    assert stack.redis.xlen(stack.stream) == 1

    stack.start_worker()
    stack.start_worker("worker-2")
    completed = stack.wait_status(run_id, "succeeded")
    stack.start_dispatcher()
    wait_for(lambda: stack.outbox_event(run_id)["published_at"] is not None,
             "Outbox replay after dispatcher restart")
    messages = stack.redis.xrange(stack.stream)
    assert len(messages) == 2 and messages[0][1] == messages[1][1]
    assert messages[0][1] == {"run_id": run_id, "event_id": str(event["id"])}

    def duplicate_acknowledged():
        groups = stack.redis.xinfo_groups(stack.stream)
        group = next(group for group in groups if group["name"] == stack.group)
        return group["last-delivered-id"] == messages[-1][0] and group["pending"] == 0

    wait_for(duplicate_acknowledged, "duplicate message acknowledgement")
    assert stack.get_run(run_id) == completed
    assert completed["attempt"] == 1 and completed["result"] == {"delivery": "once"}
