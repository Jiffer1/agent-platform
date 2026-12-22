from contextlib import asynccontextmanager
import json
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status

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


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/runs", status_code=status.HTTP_202_ACCEPTED)
def submit_run(input: RunInput, store: Store) -> RunAccepted:
    try:
        json.dumps(input.payload, allow_nan=False)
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
