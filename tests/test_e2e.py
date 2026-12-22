"""MVP acceptance tests across independent API, dispatcher and Worker processes."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import socketserver
from select import select as socket_select
import subprocess
import sys
import time
from threading import Event, Thread
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID, uuid4

import httpx
import pytest
from redis import Redis
from sqlalchemy import create_engine, select
from sqlalchemy.engine import make_url

from agent_platform.storage import PostgresRunStore
from agent_platform.storage.schema import outbox, runs
from agent_platform.events import stream_key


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
        if "agent_session" not in self.client.cookies:
            self.client.headers["X-CSRF-Protection"] = "1"
            result = self.client.post("/auth/register", json={"username": "tester", "password": "passphrase"})
            assert result.status_code == 201, result.text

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
        def delete_run_events():
            with engine.connect() as connection:
                keys = [stream_key(run_id) for run_id in connection.execute(select(runs.c.id)).scalars()]
            if keys:
                redis.delete(*keys)
        cleanup.callback(delete_run_events)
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


@pytest.fixture
def model_service():
    requests = []
    gates = {prompt: Event() for prompt in ("streaming", "outage")}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, self.headers.get("Authorization"), body))
            prompt = body["messages"][-1]["content"]
            attempt = sum(item[2]["messages"][-1]["content"] == prompt for item in requests)
            if prompt == "auth" or (attempt == 1 and (
                    prompt == "rate limit" or body["messages"][-1]["role"] == "tool")):
                self.send_response(401 if prompt == "auth" else 429)
                self.end_headers()
                self.wfile.write(b"private upstream error")
                return

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()

            def event(value):
                self.wfile.write(("data: " + json.dumps(value) + "\n\n").encode())
                self.wfile.flush()

            event({"choices": [{"index": 0, "delta": {"content": "Hello "}, "finish_reason": None}]})
            if prompt == "calculate":
                calls = [{"index": i, "id": f"call-{i}", "type": "function", "function": {
                    "name": "add", "arguments": json.dumps({"a": i, "b": 3})}} for i in range(2)]
                event({"choices": [{"index": 0, "delta": {"tool_calls": calls}, "finish_reason": "tool_calls"}]})
                event({"choices": [], "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6}})
                self.wfile.write(b"data: [DONE]\n\n")
                return
            if prompt == "interrupted" and attempt == 1:
                return  # Close the connection after a delta, without [DONE].
            if prompt in gates and not gates[prompt].wait(timeout=20):
                return
            event({"choices": [{"index": 0, "delta": {"content": "world"}, "finish_reason": "stop"}]})
            event({"choices": [], "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}})
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1", requests, gates
        finally:
            for gate in gates.values():
                gate.set()
            server.shutdown()
            thread.join()


def test_agent_run_lifecycle(stack, model_service):
    base_url, requests, _ = model_service
    stack.env.update({
        "AGENT_MODEL_BASE_URL": base_url,
        "AGENT_MODEL_API_KEY": "e2e-model-key",
        "AGENT_MODEL_MODEL": "e2e-model",
        "AGENT_MODEL_TIMEOUT_SECONDS": "5",
        "AGENT_MODEL_INCLUDE_USAGE": "true",
    })
    stack.start_api()
    stack.start_dispatcher()
    stack.start_worker()

    def submit_agent(prompt):
        return stack.submit("agent", {"messages": [
            {"role": "system", "content": "Be concise"}, {"role": "user", "content": prompt},
        ]})

    expected_result = {"text": "Hello world", "finish_reason": "stop", "usage": {
        "input_tokens": 3, "output_tokens": 2, "total_tokens": 5,
    }}
    success_id = submit_agent("success")
    success = stack.wait_status(success_id, "succeeded")
    assert success["result"] == expected_result and success["attempt"] == 1
    assert success["error"] is None
    assert success["input"]["payload"] == {"messages": [
        {"role": "system", "content": "Be concise"}, {"role": "user", "content": "success"},
    ]}
    assert "e2e-model-key" not in json.dumps(success)

    auth_id = submit_agent("auth")
    auth = stack.wait_status(auth_id, "failed")
    assert auth["error"]["code"] == "authentication_failed" and auth["attempt"] == 1
    assert auth["result"] is None and "private upstream error" not in json.dumps(auth)

    interrupted_id = submit_agent("interrupted")
    failed = stack.wait_status(interrupted_id, "failed")
    assert failed["error"]["code"] == "stream_interrupted"
    partial, = stack.client.get(f"/runs/{interrupted_id}/steps").json()
    assert partial["status"] == "failed" and partial["result"]["text"] == "Hello "
    assert failed["result"] is None and failed["attempt"] == 1

    rate_id = submit_agent("rate limit")
    retrying = stack.wait_status(rate_id, "retrying")
    assert retrying["error"]["code"] == "rate_limited" and retrying["attempt"] == 1
    retried = stack.wait_status(rate_id, "succeeded")
    assert retried["attempt"] == 2 and retried["result"] == expected_result
    assert retried["error"] is None
    assert stack.get_run(interrupted_id) == failed
    assert [body["messages"][-1]["content"] for _, _, body in requests].count("interrupted") == 1

    response = stack.client.post(f"/runs/{interrupted_id}/retry", headers={"Idempotency-Key": str(uuid4())})
    assert response.status_code == 202
    child_id = response.json()["id"]
    assert child_id != interrupted_id
    child = stack.wait_status(child_id, "succeeded")
    assert child["retry_of_run_id"] == interrupted_id and child["input"] == failed["input"]
    assert child["attempt"] == 1 and child["result"] == expected_result
    assert stack.get_run(interrupted_id) == failed

    assert [body["messages"][-1]["content"] for _, _, body in requests] == [
        "success", "auth", "interrupted", "rate limit", "rate limit", "interrupted",
    ]
    for path, authorization, body in requests:
        assert path == "/v1/chat/completions" and authorization == "Bearer e2e-model-key"
        assert body["model"] == "e2e-model" and body["stream"] is True
        assert body["stream_options"] == {"include_usage": True}

    stack.stop_all()
    stack.start_api()
    assert stack.get_run(success_id) == success
    assert stack.get_run(auth_id) == auth
    assert stack.get_run(interrupted_id) == failed
    assert stack.get_run(rate_id) == retried
    assert stack.get_run(child_id) == child


@pytest.fixture
def redis_proxy(stack):
    """Cut only this test stack's TCP connections, leaving shared Redis intact."""
    target = urlsplit(stack.env["AGENT_REDIS_URL"])
    unavailable = Event()

    class Relay(socketserver.BaseRequestHandler):
        def handle(self):
            if unavailable.is_set():
                return
            try:
                with socket.create_connection((target.hostname, target.port or 6379), timeout=2) as upstream:
                    while not unavailable.is_set():
                        ready, _, _ = socket_select([self.request, upstream], [], [], 0.05)
                        for source in ready:
                            data = source.recv(65536)
                            if not data:
                                return
                            destination = upstream if source is self.request else self.request
                            destination.sendall(data)
            except OSError:
                return

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Relay) as server:
        server.daemon_threads = True
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        userinfo = target.netloc.rsplit("@", 1)[0] + "@" if "@" in target.netloc else ""
        stack.env["AGENT_REDIS_URL"] = urlunsplit(target._replace(netloc=f"{userinfo}127.0.0.1:{server.server_address[1]}"))
        try:
            yield unavailable
        finally:
            unavailable.set()
            server.shutdown()
            thread.join()


def sse_frames(response):
    frame = {}
    for line in response.iter_lines():
        if line.startswith(":"):
            yield {"event": "heartbeat"}
        elif not line:
            if frame:
                yield frame
                frame = {}
        else:
            key, _, value = line.partition(":")
            frame[key] = json.loads(value.lstrip()) if key == "data" else value.lstrip()


def until_event(frames, kind):
    for frame in frames:
        if frame["event"] == kind:
            return frame
    pytest.fail(f"SSE ended before {kind}")


def start_event_stack(stack, model_service):
    base_url, _, _ = model_service
    stack.env.update({
        "AGENT_MODEL_BASE_URL": base_url, "AGENT_MODEL_API_KEY": "local-test-key",
        "AGENT_MODEL_MODEL": "local-model", "AGENT_MODEL_TIMEOUT_SECONDS": "20",
        "AGENT_EVENT_RETENTION_SECONDS": "60", "AGENT_EVENT_MAX_LENGTH": "100",
        "AGENT_EVENT_READ_BATCH": "2",
    })
    stack.start_api()
    stack.start_dispatcher()
    stack.start_worker()


def submit_prompt(stack, prompt):
    return stack.submit("agent", {"messages": [{"role": "user", "content": prompt}]})


def test_sse_reconnect_independent_readers_and_partial_failure(stack, model_service):
    start_event_stack(stack, model_service)
    _, requests, gates = model_service
    assert stack.client.get(f"/runs/{uuid4()}/events").status_code == 404
    run_id = submit_prompt(stack, "streaming")
    path = f"/runs/{run_id}/events"
    assert stack.client.get(path, headers={"Last-Event-ID": "bad"}).status_code == 422
    with stack.client.stream("GET", path) as first:
        assert first.status_code == 200 and "text/event-stream" in first.headers["content-type"]
        frames = sse_frames(first)
        delta = until_event(frames, "model.text_delta")
        assert delta["data"]["data"] == {"round": 1, "text": "Hello "}
        assert delta["data"]["attempt"] == 1
        until_event(frames, "heartbeat")
        assert stack.get_run(run_id)["status"] == "running"
        with stack.client.stream("GET", path) as second:
            other_frames = sse_frames(second)
            assert until_event(other_frames, "model.text_delta")["id"] == delta["id"]
            first.close()  # Another reader and the model both remain active.
            gates["streaming"].set()
            with stack.client.stream("GET", path, headers={"Last-Event-ID": delta["id"]}) as resumed:
                resumed_frames = list(sse_frames(resumed))
            assert [item["event"] for item in resumed_frames if item["event"] != "heartbeat"] == [
                "model.text_delta", "model.completed", "run.completed",
            ]
            assert resumed_frames[0]["data"]["data"] == {"round": 1, "text": "world"}
            assert until_event(other_frames, "run.completed")["id"] == resumed_frames[-1]["id"]
    completed = stack.get_run(run_id)
    assert completed["status"] == "succeeded" and completed["result"]["text"] == "Hello world"
    stack.redis.xtrim(stream_key(UUID(run_id)), maxlen=1, approximate=False)
    for headers in ({}, {"Last-Event-ID": delta["id"]}, {"Last-Event-ID": "999999999999999999-0"}):
        with stack.client.stream("GET", path, headers=headers) as trimmed:
            history = list(sse_frames(trimmed))
        assert history[0]["event"] == "stream.reset" and history[-1]["event"] == "run.completed"
    assert stack.get_run(run_id) == completed
    failed_id = submit_prompt(stack, "interrupted")
    with stack.client.stream("GET", f"/runs/{failed_id}/events") as response:
        events = list(sse_frames(response))
    assert [item["event"] for item in events if item["event"].startswith("model.")] == ["model.text_delta"]
    assert events[-1]["event"] == "run.failed" and stack.get_run(failed_id)["result"] is None
    assert len(requests) == 2


def test_redis_outage_does_not_fail_or_repeat_agent_and_reconciles_events(stack, model_service, redis_proxy):
    start_event_stack(stack, model_service)
    _, requests, gates = model_service
    run_id = submit_prompt(stack, "outage")
    path = f"/runs/{run_id}/events"
    key = stream_key(UUID(run_id))
    with stack.client.stream("GET", path) as stream:
        frames = sse_frames(stream)
        first = until_event(frames, "model.text_delta")
        redis_proxy.set()
        until_event(frames, "stream.unavailable")
        assert list(frames) == []
        assert stack.client.get(path).status_code == 503
        assert stack.get_run(run_id)["status"] == "running"
        queued_id = submit_prompt(stack, "queued during outage")
        assert stack.get_run(queued_id)["status"] == "queued"
        gates["outage"].set()
        completed = stack.wait_status(run_id, "succeeded")
        assert completed["attempt"] == 1 and completed["result"]["text"] == "Hello world"
        assert completed["result"]["usage"]["total_tokens"] == 5
        assert len(requests) == 1 and stack.redis.ttl(key) == -1
        assert all(json.loads(fields["event"])["type"] != "run.completed" for _, fields in stack.redis.xrange(key))
    redis_proxy.clear()
    wait_for(lambda: stack.redis.ttl(key) > 0, "retention repaired after Redis reconnect")
    with stack.client.stream("GET", path, headers={"Last-Event-ID": first["id"]}) as restored:
        terminal = until_event(sse_frames(restored), "run.completed")
        assert "id" not in terminal  # PostgreSQL fallback, no Redis entry existed.
    assert stack.get_run(run_id) == completed
    queued = stack.wait_status(queued_id, "succeeded")
    assert queued["attempt"] == 1 and queued["result"]["text"] == "Hello world"
    # Re-deliver a completed Run's dispatch message after recovery.
    stack.redis.xadd(stack.stream, {"run_id": run_id, "event_id": str(stack.outbox_event(run_id)["id"])})
    wait_for(lambda: stack.redis.xpending(stack.stream, stack.group)["pending"] == 0
             and stack.redis.xinfo_groups(stack.stream)[0]["lag"] == 0, "duplicate acknowledged")
    assert len(requests) == 2 and stack.get_run(run_id) == completed
    # Expired history still produces an explicit reset and a durable terminal record.
    stack.redis.delete(key)
    with stack.client.stream("GET", path, headers={"Last-Event-ID": first["id"]}) as expired:
        events = list(sse_frames(expired))
    assert events[0]["event"] == "stream.reset" and events[-1]["event"] == "run.completed"
    assert stack.get_run(run_id) == completed


def test_tool_loop(stack, model_service):
    stack.env["AGENT_RUNTIME_RETRY_DELAY_SECONDS"] = "0"
    start_event_stack(stack, model_service)
    _, requests, _ = model_service
    run_id = submit_prompt(stack, "calculate")
    record = stack.wait_status(run_id, "succeeded")
    assert record["attempt"] == 1
    assert record["result"] == {"text": "Hello world", "finish_reason": "stop",
                                "usage": {"input_tokens": 7, "output_tokens": 4, "total_tokens": 11}}
    assert len(requests) == 3 and requests[1] == requests[2]
    assert requests[0][2]["tools"][0]["function"]["name"] == "add"
    messages = requests[1][2]["messages"]
    assert messages[-3]["content"] == "Hello "
    assert [(m["tool_call_id"], json.loads(m["content"])["data"]) for m in messages[-2:]] == [
        ("call-0", 3), ("call-1", 4)]
    with stack.client.stream("GET", f"/runs/{run_id}/events") as response:
        events = [frame["data"] for frame in sse_frames(response)
                  if frame["event"].startswith(("model.", "tool."))]
    assert [(e["type"], e["data"]["round"]) for e in events] == [
        ("model.text_delta", 1), ("model.completed", 1),
        ("tool.requested", 1), ("tool.requested", 1),
        ("tool.completed", 1), ("tool.completed", 1),
        ("model.retrying", 2), ("model.text_delta", 2), ("model.text_delta", 2),
        ("model.completed", 2)]
