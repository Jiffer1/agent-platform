"""Quota policy and content-free per-step accounting."""
from uuid import UUID
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import text

from agent_platform.api.auth import CurrentUser, Admin
from agent_platform.storage import quota


router = APIRouter()


class Policy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    tokens: int = Field(ge=0, le=10**15)
    max_active: int = Field(ge=0, le=10**6)
    period: Literal["daily", "monthly", "fixed"]


class Adjustment(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    input_tokens: int = Field(ge=0, le=10**15)
    output_tokens: int = Field(ge=0, le=10**15)


@router.get("/quota")
def mine(request: Request, user: CurrentUser):
    with request.app.state.run_store.engine.begin() as conn:
        return quota.snapshot(conn, user.id)


@router.get("/quota/ledger")
def ledger(request: Request, user: CurrentUser, limit: int = Query(50, ge=1, le=100),
           offset: int = Query(0, ge=0)):
    with request.app.state.run_store.engine.connect() as conn:
        return conn.execute(text("""
            SELECT l.step_id,s.run_id,l.model,l.reserved_at,l.period,l.period_start,l.period_end,
                l.input_estimate,l.reserved,l.source,l.basis,l.input_tokens,l.output_tokens,
                l.cost,l.price_version,l.input_price,l.output_price,l.settled_at
            FROM usage_ledger l JOIN steps s ON s.id=l.step_id
            WHERE l.user_id=:owner ORDER BY l.reserved_at DESC,l.step_id LIMIT :limit OFFSET :offset
        """), dict(owner=user.id, limit=limit, offset=offset)).mappings().all()


@router.put("/admin/users/{user_id}/quota")
def update_policy(request: Request, admin: Admin, user_id: UUID, body: Policy):
    with request.app.state.run_store.engine.begin() as conn:
        quota.lock(conn)
        if not conn.scalar(text("SELECT id FROM users WHERE id=:id"), dict(id=user_id)):
            raise HTTPException(404, "user not found")
        conn.execute(text("""
            INSERT INTO user_quotas (user_id,tokens,period,max_active)
            VALUES (:id,:tokens,:period,:max_active)
            ON CONFLICT (user_id) DO UPDATE SET tokens=EXCLUDED.tokens, period=EXCLUDED.period,
                max_active=EXCLUDED.max_active
        """), dict(id=user_id, **body.model_dump()))
        return quota.snapshot(conn, user_id)


@router.put("/admin/usage/{step_id}")
def correct_usage(request: Request, admin: Admin, step_id: UUID, body: Adjustment):
    with request.app.state.run_store.engine.begin() as conn:
        try:
            quota.correct(conn, step_id, body.input_tokens, body.output_tokens, admin.id)
        except LookupError:
            raise HTTPException(404, "step not found") from None
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from None
    return dict(step_id=step_id, source="corrected", **body.model_dump())
