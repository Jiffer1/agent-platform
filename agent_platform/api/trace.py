from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request
from sqlalchemy import text

from agent_platform.api.auth import CurrentUser

router = APIRouter()


@router.get("/runs/{run_id}/steps")
def steps(run_id: UUID, request: Request, user: CurrentUser,
          offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=100)):
    with request.app.state.run_store.engine.connect() as conn:
        params = dict(run=run_id, owner=user.id, offset=offset, limit=limit)
        if not conn.scalar(text("SELECT id FROM runs WHERE id=:run AND user_id=:owner"), params):
            raise HTTPException(404, "run not found")
        return conn.execute(text("""
            SELECT s.* FROM steps s JOIN runs r ON s.run_id=r.id
            WHERE r.id=:run AND r.user_id=:owner ORDER BY seq LIMIT :limit OFFSET :offset
        """), params).mappings().all()
