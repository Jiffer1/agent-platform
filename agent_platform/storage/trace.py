"""Claim-scoped journal. Never retry the operation whose result we are saving."""
import json
from time import sleep
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from agent_platform.models import ModelError
from agent_platform.storage import checkpoint, quota, waiting
from agent_platform.storage.postgres import _locked_run, _now, _valid_claim


def encode(value):
    return None if value is None else json.dumps(value, allow_nan=False)


class Journal:
    def __init__(self, engine, claim):
        self.engine = engine
        self.claim = claim
        self.run_id = claim.run.id

    def lock(self, conn):
        row = _locked_run(conn, self.run_id)
        if not _valid_claim(row, self.claim.token, _now(conn)):
            raise RuntimeError("stale claim")
        return row

    def start(self, number, request, name, provider=None):
        with self.engine.begin() as conn:
            step = self._start(conn, number, request, name, provider)
        if step is None:
            raise ModelError("blocked", "quota_exhausted", "Insufficient token quota")
        return step

    def _start(self, conn, number, request, name, provider):
        step = uuid4()
        model = provider is not None
        row = self.lock(conn)
        cp = checkpoint.load(conn, self.run_id)
        if (not cp or cp["deadline"] <= _now(conn) or cp["progress"]["round"] != number
                or cp["phase"] not in (("model","retry") if model else ("tools",))):
            raise RuntimeError("invalid execution boundary")
        if model:
            required = quota.reserve(conn, row["user_id"], step, request, name)
            self.lock(conn)
            if required:
                waiting.pause(conn, self.run_id, required, _now(conn))
                return None
        conn.execute(text("""
            INSERT INTO steps(id,run_id,seq,attempt,round,request_no,kind,call_id,
                              name,provider,status,request)
            SELECT :id,:run,count(*)+1,:attempt,:round,
                CASE WHEN :model THEN count(*) FILTER (WHERE round=:round AND kind='model')+1 END,
                :kind,:call,:name,:provider,'running',CAST(:request AS jsonb)
            FROM steps WHERE run_id=:run
        """), dict(id=step, run=self.run_id, attempt=row["attempt"], round=number,
                   model=model, kind="model" if model else "tool",
                   call=None if model else request.id, name=name, provider=provider,
                   request=request.model_dump_json()))
        return step

    def finish(self, step, result, error=None):
        for retry in range(3):
            try:
                self._finish(step, result, error)
                return
            except SQLAlchemyError:
                if retry == 2:
                    raise
                sleep(0.05 * (retry + 1))

    def _finish(self, step, result, error):
        with self.engine.begin() as conn:
            self.lock(conn)
            saved = conn.execute(text("""
                UPDATE steps SET status=:status, finished_at=clock_timestamp(),
                    result=CAST(:result AS jsonb), error=CAST(:error AS jsonb), usage=CAST(:usage AS jsonb)
                WHERE id=:step AND run_id=:run AND attempt=:attempt AND status='running'
                RETURNING *
            """), dict(status="failed" if error else "succeeded", result=encode(result),
                       error=encode(error), usage=encode((result or {}).get("usage")),
                       step=step, run=self.run_id, attempt=self.claim.run.attempt)).mappings().first()
            if saved:
                if saved["kind"] == "model":
                    quota.settle(conn, saved)
                self.lock(conn)
                checkpoint.advance(conn, saved)
            else:
                prior = conn.execute(text("""
                    SELECT result,error FROM steps WHERE id=:step AND run_id=:run
                        AND attempt=:attempt AND status!='running'
                """), dict(step=step, run=self.run_id, attempt=self.claim.run.attempt)).one()
                if prior.result != result or prior.error != error:
                    raise RuntimeError("conflicting step result")
