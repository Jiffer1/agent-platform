"""Anonymous readiness probe for database and event transport."""
from fastapi import APIRouter, HTTPException, Request
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

router = APIRouter()


@router.get("/ready")
def readiness(request: Request):
    state = request.app.state
    try:
        with state.run_store.engine.connect() as conn:
            conn.execute(text("SELECT id FROM runs LIMIT 0"))
        state.cache.ping()
    except (RedisError, SQLAlchemyError):
        raise HTTPException(503, "dependency unavailable") from None
    return {"status": "ready"}
