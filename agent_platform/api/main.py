from contextlib import asynccontextmanager
import json
import math
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import Response
from pydantic import JsonValue

from agent_platform.contracts import (
    RunAccepted, RunConflict, RunInput, RunNotFound, RunRecord, RunStore,
)
from agent_platform.storage import PostgresRunStore, create_storage_engine


@asynccontextmanager
async def lifespan(app: FastAPI):
    engine = create_storage_engine()
    app.state.run_store = PostgresRunStore(engine)
    try:
        yield
    finally:
        engine.dispose()


app = FastAPI(title="Agent Platform", lifespan=lifespan)


def get_run_store(request: Request) -> RunStore:
    return request.app.state.run_store


Store = Annotated[RunStore, Depends(get_run_store)]


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, error: RequestValidationError) -> Response:
    try:
        return await request_validation_exception_handler(request, error)
    except ValueError:
        # Invalid values such as NaN cannot be echoed in a JSON error response.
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
def submit_run(input: RunInput, store: Store) -> RunAccepted:
    try:
        validate_jsonb(input.payload)
    except ValueError as error:
        raise HTTPException(status_code=422, detail="payload must contain valid JSON values") from error
    record = store.create(input)
    return RunAccepted(id=record.id)


@app.get("/runs/{run_id}")
def get_run(run_id: UUID, store: Store) -> RunRecord:
    record = store.get(run_id)
    if record is None:
        raise HTTPException(status_code=404, detail="run not found")
    return record


@app.post("/runs/{run_id}/retry", status_code=status.HTTP_202_ACCEPTED)
def retry_run(
    run_id: UUID,
    idempotency_key: Annotated[UUID, Header(alias="Idempotency-Key")],
    store: Store,
) -> RunAccepted:
    try:
        record = store.retry(run_id, idempotency_key)
    except RunNotFound as error:
        raise HTTPException(status_code=404, detail="run not found") from error
    except RunConflict as error:
        raise HTTPException(status_code=409, detail="run is not failed") from error
    return RunAccepted(id=record.id)
