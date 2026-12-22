"""Atomic admission and per-model-request reservations under one transaction lock.

All mutation callers own the transaction. The lock is only held for local DB work,
never while waiting for a model response.
"""
from datetime import timedelta, timezone
from decimal import Decimal
import json

from pydantic import Field, NonNegativeInt
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import text

from agent_platform.context import ContextSettings, estimate


class QuotaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AGENT_QUOTA_", extra="ignore")
    default_tokens: NonNegativeInt = 100000
    default_active: NonNegativeInt = 20
    global_tokens: NonNegativeInt = 10000000
    global_active: NonNegativeInt = 1000
    input_price: Decimal = Field(default=Decimal("1"), ge=0)
    output_price: Decimal = Field(default=Decimal("2"), ge=0)
    price_version: str = Field(default="example-v1", min_length=1)


class QuotaLimit(Exception):
    pass


def lock(conn):
    conn.execute(text("SELECT pg_advisory_xact_lock(172903, 12)"))
    return conn.scalar(text("SELECT clock_timestamp()")).astimezone(timezone.utc)


def policy(conn, user_id, settings):
    row = conn.execute(text("""
        SELECT tokens, period, max_active FROM user_quotas WHERE user_id=:owner
    """), dict(owner=user_id)).mappings().first()
    return row or dict(tokens=settings.default_tokens, period="daily", max_active=settings.default_active)


def bounds(now, period):
    if period == "fixed":
        return None, None
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "monthly":
        start = start.replace(day=1)
        return start, (start + timedelta(days=32)).replace(day=1)
    return start, start + timedelta(days=1)


def active_counts(conn, user_id):
    return conn.execute(text("""
        SELECT count(*) AS platform, count(*) FILTER (WHERE user_id=:owner) AS personal
        FROM runs WHERE status NOT IN ('succeeded','failed')
    """), dict(owner=user_id)).one()


def admit(conn, user_id):
    lock(conn)
    settings = QuotaSettings()
    counts = active_counts(conn, user_id)
    if counts.platform >= settings.global_active:
        raise QuotaLimit("platform active run limit")
    if user_id is not None and counts.personal >= policy(conn, user_id, settings)["max_active"]:
        raise QuotaLimit("user active run limit")


def usage(conn, start, end, user_id=None):
    # Period selection uses reservation time, even when settlement arrives later.
    filters, params = [], {}
    if user_id is not None:
        filters.append("user_id=:owner")
        params["owner"] = user_id
    if start is not None:
        filters.append("reserved_at>=:start AND reserved_at<:end")
        params.update(start=start, end=end)
    totals = conn.execute(text("""
        SELECT sum(reserved) FILTER (WHERE source='reserved') AS reserved,
               sum(input_tokens+output_tokens) FILTER (WHERE source IN ('actual','corrected')) AS actual,
               sum(input_tokens+output_tokens) FILTER (WHERE source='estimated') AS estimated
        FROM usage_ledger WHERE
    """ + " AND ".join(filters or ["true"])), params).mappings().one()
    summary = {key: int(value or 0) for key, value in totals.items()}
    return dict(**summary, used=summary["actual"] + summary["estimated"])


def snapshot(conn, user_id):
    now = lock(conn)
    limits = policy(conn, user_id, QuotaSettings())
    start, end = bounds(now, limits["period"])
    totals = usage(conn, start, end, user_id)
    balance = limits["tokens"] - totals["used"] - totals["reserved"]
    return dict(**limits, **totals, period_start=start, period_end=end,
                active=active_counts(conn, user_id).personal,
                remaining=max(0, balance), overage=max(0, -balance))


def _available(conn, user_id, required, now, settings, limits):
    platform = usage(conn, *bounds(now, "daily"))
    if platform["used"] + platform["reserved"] + required > settings.global_tokens:
        return False
    if user_id is None:  # legacy unowned runs are still subject to platform caps
        return True
    personal = usage(conn, *bounds(now, limits["period"]), user_id)
    return personal["used"] + personal["reserved"] + required <= limits["tokens"]


def affordable(conn, user_id, required):
    now = lock(conn)
    settings = QuotaSettings()
    return _available(conn, user_id, required, now, settings, policy(conn, user_id, settings))


def reserve(conn, user_id, step, request, model):
    now = lock(conn)
    existing = conn.execute(text("""
        SELECT user_id, model FROM usage_ledger WHERE step_id=:step
    """), dict(step=step)).first()
    if existing:
        if existing.user_id != user_id or existing.model != model:
            raise ValueError("conflicting model reservation")
        return 0

    settings = QuotaSettings()
    limits = policy(conn, user_id, settings)
    prompt = estimate(request)
    required = prompt + ContextSettings().output_tokens + 64
    if not _available(conn, user_id, required, now, settings, limits):
        return required
    start, end = bounds(now, limits["period"])
    conn.execute(text("""
        INSERT INTO usage_ledger(step_id,user_id,reserved_at,period,period_start,period_end,
            model,price_version,input_price,output_price,input_estimate,reserved,source,basis)
        VALUES (:step,:owner,:now,:period,:start,:end,:model,:version,:input_price,:output_price,
                :prompt,:required,'reserved','request_bytes_framing_output_cap_margin64')
    """), dict(step=step, owner=user_id, now=now, period=limits["period"], start=start, end=end,
               model=model, version=settings.price_version, input_price=settings.input_price,
               output_price=settings.output_price, prompt=prompt, required=required))
    return 0


def _charge(conn, step_id, source, basis, incoming, outgoing, admin=None):
    conn.execute(text("""
        UPDATE usage_ledger SET source=:source, basis=:basis, input_tokens=:incoming,
            output_tokens=:outgoing, settled_at=clock_timestamp(), corrected_by=:admin,
            cost=(:incoming * input_price + :outgoing * output_price) / 1000000
        WHERE step_id=:step
    """), dict(source=source, basis=basis, incoming=incoming, outgoing=outgoing,
               step=step_id, admin=admin))


def settle(conn, step):
    if step["kind"] != "model":
        return
    lock(conn)
    entry = conn.execute(text("""
        SELECT input_estimate,reserved FROM usage_ledger WHERE step_id=:step AND source='reserved'
    """), dict(step=step["id"])).first()
    if not entry:
        return  # already settled, corrected, or predates the ledger
    error = step["error"] or {}
    counts = step["usage"]
    if counts:
        charge = ("actual", "provider_usage", counts["input_tokens"], counts["output_tokens"])
    elif error.get("kind") == "safe_retry" or error.get("code") in (
        "configuration_error", "authentication_failed"
    ):
        charge = ("released", "not_sent_or_rejected", 0, 0)
    elif step["status"] == "succeeded" and step["result"]:
        output = step["result"]
        size = len(output.get("text", "").encode())
        if output.get("tool_calls"):
            size += len(json.dumps(output["tool_calls"], ensure_ascii=False).encode())
        charge = ("estimated", "request_and_output_bytes", entry.input_estimate, max(1, size))
    else:
        charge = ("estimated", "uncertain_full_reservation", entry.input_estimate,
                  entry.reserved - entry.input_estimate)
    _charge(conn, step["id"], *charge)


def correct(conn, step_id, incoming, outgoing, admin):
    lock(conn)
    row = conn.execute(text("""
        SELECT source,input_tokens,output_tokens FROM usage_ledger WHERE step_id=:step
    """), dict(step=step_id)).first()
    if not row:
        raise LookupError("unknown step")
    if row.source == "corrected" and (row.input_tokens, row.output_tokens) == (incoming, outgoing):
        return
    if row.source != "estimated":
        raise ValueError("only estimates may be corrected")
    _charge(conn, step_id, "corrected", "verified_adjustment", incoming, outgoing, admin)
