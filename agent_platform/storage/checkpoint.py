"""The Run lock serializes progress, lease expiry, and parallel tool completions."""
from datetime import timedelta
import json
from hashlib import sha256
from time import monotonic

from sqlalchemy import text

from agent_platform.models import ModelError


def load(conn, rid):
    return conn.execute(text("SELECT * FROM checkpoints WHERE run_id=:id"),
                        dict(id=rid)).mappings().first()


def prepare(journal, runtime, definitions):
    model = getattr(runtime.provider, "settings", None)
    config = dict(limits=runtime.limits.model_dump(), provider=type(runtime.provider).__name__,
                  model=getattr(model, "model", ""), version=1,
                  endpoint=sha256(getattr(model, "base_url", "").encode()).hexdigest(),
                  tools=[d.model_dump(mode="json") for d in definitions],
                  input_tokens=runtime.context.input_tokens, output_tokens=runtime.context.output_tokens)
    with journal.engine.begin() as conn:
        row = journal.lock(conn)
        rid = journal.run_id
        cp = load(conn, rid)
        if cp is None:
            if row["recovery_count"] or conn.scalar(text(
                    "SELECT 1 FROM steps WHERE run_id=:id LIMIT 1"), dict(id=rid)):
                raise RuntimeError("missing checkpoint")
            initial = dict(round=1, retries=0, tools=0, pending=[], completed=[], recoveries=0)
            conn.execute(text("""
                INSERT INTO checkpoints VALUES(:id,:attempt,:deadline,'model',
                    CAST(:config AS jsonb), CAST(:progress AS jsonb))
            """), dict(id=rid, attempt=row["attempt"], config=json.dumps(config),
                       progress=json.dumps(initial),
                       deadline=row["started_at"] + timedelta(seconds=runtime.limits.timeout_seconds)))
            cp = load(conn, rid)
        if cp["config"] != config:
            raise ModelError("failure", "configuration_changed", "Checkpoint configuration changed")
        conn.execute(text("UPDATE checkpoints SET attempt=:attempt WHERE run_id=:id"),
                     dict(id=rid, attempt=row["attempt"]))
        journal.progress = cp["progress"]
        journal.models, journal.results = {}, {}
        for item in conn.execute(text("SELECT * FROM steps WHERE run_id=:id ORDER BY seq"),
                                 dict(id=rid)).mappings():
            if item["status"] == "running" or str(item["id"]) not in journal.progress["completed"]:
                raise RuntimeError("unconfirmed step")
            if item["kind"] == "tool":
                journal.results[item["round"], item["call_id"]] = item["result"]
            elif item["status"] == "succeeded":
                journal.models[item["round"]] = item["result"]
        now = conn.scalar(text("SELECT clock_timestamp()"))
        return monotonic() + (cp["deadline"] - now).total_seconds()


def advance(conn, step):
    rid = step["run_id"]
    cp = load(conn, rid)
    p = cp["progress"]
    limits = cp["config"]["limits"]
    p["completed"].append(str(step["id"]))
    result = step["result"]
    if step["round"] != p["round"]:
        raise RuntimeError("invalid round")
    if step["kind"] == "model":
        if step["error"]:
            phase = "unsafe"
            if step["error"]["kind"] == "safe_retry":
                if p["round"] == 1:
                    p["first_failures"] = p.get("first_failures", 0) + 1
                    phase = "retry"
                else:
                    p["retries"] += 1
                    if p["retries"] <= limits["max_retries"]:
                        phase = "model"
        else:
            p["pending"] = result.get("tool_calls", [])
            p["tools"] += len(p["pending"])
            phase = "tools" if p["pending"] else "final"
            if p["tools"] > limits["max_tool_calls"] or (p["pending"] and p["round"] >= limits["max_rounds"]):
                phase = "unsafe"
    else:
        remaining = [call for call in p["pending"] if call["id"] != step["call_id"]]
        if len(remaining) == len(p["pending"]):
            raise RuntimeError("unexpected tool completion")
        p["pending"] = remaining
        phase = cp["phase"]
        if (step["error"] or {}).get("code") == "execution_uncertain":
            phase = "unsafe"
        if not remaining and phase != "unsafe":
            p.update(round=p["round"] + 1, retries=0)
            phase = "model"
    conn.execute(text("""
        UPDATE checkpoints SET progress=CAST(:progress AS jsonb),phase=:phase WHERE run_id=:id
    """), dict(id=rid, progress=json.dumps(p), phase=phase))


def recover(conn, rid, now):
    cp = load(conn, rid)
    if not cp or cp["phase"] not in ("model", "tools", "final") or cp["deadline"] <= now:
        return False
    p = cp["progress"]
    if p["recoveries"] >= cp["config"]["limits"]["max_recoveries"]:
        return False
    facts = conn.execute(text("SELECT id,status FROM steps WHERE run_id=:id"), dict(id=rid)).all()
    if any(s.status == "running" for s in facts) or {str(s.id) for s in facts} != set(p["completed"]):
        return False
    p["recoveries"] += 1
    conn.execute(text("UPDATE checkpoints SET progress=CAST(:p AS jsonb) WHERE run_id=:id"),
                 dict(id=rid,p=json.dumps(p)))
    return True
