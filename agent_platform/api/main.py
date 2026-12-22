from contextlib import asynccontextmanager
import json
import math
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from agent_platform.api import conversations, trace, quota, readiness
from agent_platform.storage.quota import QuotaLimit
from agent_platform.api.auth import CurrentUser, csrf, current_user, router
from fastapi.exceptions import RequestValidationError
from fastapi.responses import Response, StreamingResponse
from pydantic import JsonValue
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool

from agent_platform.api.run_events import read_events, reader_client, valid_cursor
from agent_platform.config import Settings
from agent_platform.events import RunEventPublisher, event_client

from agent_platform.contracts import (
    RunAccepted, RunConflict, RunInput, RunNotFound, RunRecord, RunStore,
)
from agent_platform.storage import PostgresRunStore, create_storage_engine


@asynccontextmanager
async def lifespan(app: FastAPI):
    engine = create_storage_engine()
    settings = Settings()
    redis = event_client(settings)
    app.state.cache = redis
    app.state.event_settings = settings
    app.state.run_store = PostgresRunStore(engine, RunEventPublisher(redis, settings).status)
    try:
        yield
    finally:
        redis.close()
        engine.dispose()


app = FastAPI(title="Agent Platform", lifespan=lifespan, dependencies=[Depends(csrf)])
app.include_router(router)
app.include_router(conversations.router)
app.include_router(trace.router)
app.include_router(quota.router)
app.include_router(readiness.router)


@app.exception_handler(QuotaLimit)
async def active_limit(request, error):
    return Response('{"detail":"active run limit"}', status_code=429, media_type="application/json")


@app.exception_handler(RunConflict)
async def busy(request, error):
    return Response('{"detail":"conversation busy"}', status_code=409, media_type="application/json")


def get_run_store(request: Request) -> RunStore:
    return request.app.state.run_store


Store = Annotated[RunStore, Depends(get_run_store)]


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, error: RequestValidationError) -> Response:
    # Do not echo password fields or any other untrusted request contents.
    if request.url.path.startswith("/auth/"):
        return Response(content='{"detail":"invalid account request"}',
                        media_type="application/json", status_code=422)
    details = [
        {key: item[key] for key in ("type", "loc", "msg")}
        for item in error.errors()
    ]
    return Response(content=json.dumps({"detail": details}, ensure_ascii=True),
                    media_type="application/json", status_code=422)


def validate_jsonb(value: JsonValue) -> None:
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("JSONB strings cannot contain a NUL character")
        value.encode("utf-8")
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("JSON numbers must be finite")
    elif isinstance(value, list):
        for item in value:
            validate_jsonb(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            validate_jsonb(key)
            validate_jsonb(item)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/runs", status_code=status.HTTP_202_ACCEPTED)
def submit_run(input: RunInput, store: Store, user: CurrentUser) -> RunAccepted:
    try:
        validate_jsonb(input.payload)
    except ValueError as error:
        raise HTTPException(status_code=422, detail="payload must contain valid JSON values") from error
    record = store.create(input, user_id=user.id)
    return RunAccepted(id=record.id)


@app.get("/runs/{run_id}")
def get_run(run_id: UUID, store: Store, user: CurrentUser) -> RunRecord:
    record = store.get(run_id, user_id=user.id)
    if record is None:
        raise HTTPException(status_code=404, detail="run not found")
    return record


@app.get("/runs/{run_id}/events")
async def get_run_events(run_id: UUID, request: Request, store: Store, user: CurrentUser,
                         last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None):
    record = await run_in_threadpool(store.get, run_id, user_id=user.id)
    if record is None:
        raise HTTPException(status_code=404, detail="run not found")
    cursor = last_event_id if last_event_id is not None else "0-0"
    if not valid_cursor(cursor):
        raise HTTPException(status_code=422, detail="invalid event cursor")
    settings = request.app.state.event_settings
    redis = reader_client(settings)
    try:
        await redis.ping()
    except RedisError:
        await redis.aclose()
        raise HTTPException(status_code=503, detail="event stream unavailable; query run status") from None
    async def authorized_stream():
        from contextlib import aclosing

        async with aclosing(read_events(redis, settings, store, record, cursor)) as stream:
            async for frame in stream:
                try:
                    active = await run_in_threadpool(current_user, request)
                except HTTPException:
                    return
                if active.id != user.id:
                    return
                yield frame

    return StreamingResponse(authorized_stream(),
                             media_type="text/event-stream", headers={
                                 "Cache-Control": "no-cache", "X-Accel-Buffering": "no",
                             })


@app.post("/runs/{run_id}/retry", status_code=status.HTTP_202_ACCEPTED)
def retry_run(
    run_id: UUID,
    idempotency_key: Annotated[UUID, Header(alias="Idempotency-Key")],
    store: Store,
    user: CurrentUser,
) -> RunAccepted:
    try:
        record = store.retry(run_id, idempotency_key, user_id=user.id)
    except RunNotFound as error:
        raise HTTPException(status_code=404, detail="run not found") from error
    except RunConflict as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return RunAccepted(id=record.id)

