"""Conversation access is always scoped to the session owner."""
import json
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from redis.exceptions import RedisError
from sqlalchemy import text

from agent_platform.api.auth import CurrentUser
from agent_platform.context import ContextManager
from agent_platform.contracts import RunAccepted, RunInput
from agent_platform.models import ModelError, ModelMessage, ModelRequest
from agent_platform.storage.postgres import _create_run, lock_chat
from agent_platform.tools import create_default_registry

router = APIRouter(prefix="/conversations")


class Conversation(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    title: str = Field(default="新对话", min_length=1, max_length=120, pattern=r"^[^\x00]+$")


class Prompt(BaseModel):
    model_config = ConfigDict(extra="forbid")
    content: str = Field(min_length=1, max_length=200000, pattern=r"^[^\x00]+$")


def owned(conn, cid, owner, *, lock=False):
    row = conn.execute(text("""
        SELECT id,title,created_at,version FROM conversations WHERE id=:id AND user_id=:owner
    """ + (" FOR UPDATE" if lock else "")), dict(id=cid, owner=owner)).mappings().first()
    if not row:
        raise HTTPException(404, "conversation not found")
    return row


@router.post("", status_code=201)
def create(request: Request, user: CurrentUser, body: Conversation = Conversation()):
    with request.app.state.run_store.engine.begin() as conn:
        cid = uuid4()
        conn.execute(text("INSERT INTO conversations(id,user_id,title) VALUES (:id,:owner,:title)"),
                     dict(id=cid, owner=user.id, title=body.title))
        return dict(owned(conn, cid, user.id))


@router.get("")
def conversations(request: Request, user: CurrentUser, offset: int = Query(0, ge=0),
                  limit: int = Query(50, ge=1, le=100)):
    with request.app.state.run_store.engine.connect() as conn:
        return conn.execute(text("""
            SELECT id,title,created_at,version FROM conversations WHERE user_id=:owner
            ORDER BY created_at DESC,id LIMIT :limit OFFSET :offset
        """), dict(owner=user.id, limit=limit, offset=offset)).mappings().all()


@router.get("/{cid}")
def detail(cid: UUID, request: Request, user: CurrentUser):
    with request.app.state.run_store.engine.connect() as conn:
        return dict(owned(conn, cid, user.id))


@router.get("/{cid}/messages")
def messages(cid: UUID, request: Request, user: CurrentUser, offset: int = Query(0, ge=0),
             limit: int = Query(50, ge=1, le=100)):
    with request.app.state.run_store.engine.connect() as conn:
        owned(conn, cid, user.id)
        return conn.execute(text("""
            SELECT m.seq,m.role,m.content,m.created_at,r.id AS run_id,r.status,r.error,
                m.run_id AS original_run_id
            FROM messages m JOIN LATERAL (
                SELECT id,status,error FROM runs WHERE conversation_id=m.conversation_id
                    AND ((m.role='user' AND message_no=m.seq) OR (m.role='assistant' AND id=m.run_id))
                ORDER BY created_at DESC,id LIMIT 1
            ) r ON true WHERE m.conversation_id=:id ORDER BY seq LIMIT :limit OFFSET :offset
        """), dict(id=cid, limit=limit, offset=offset)).mappings().all()


def successful_history(conn, state, cid, owner, version):
    # A version change invalidates every earlier key, including late cache fills.
    key = f"history:{owner}:{cid}:{version}"
    cache_available = True
    try:
        raw = state.cache.get(key)
        if raw:
            items = json.loads(raw)
            if isinstance(items, list):
                return [ModelMessage.model_validate(item) for item in items]
    except RedisError:
        cache_available = False
    except (ValueError, TypeError):
        pass
    rows = conn.execute(text("""
        SELECT u.content,a.content FROM messages a JOIN messages u
          ON u.conversation_id=a.conversation_id AND u.seq=a.seq-1
        WHERE a.conversation_id=:id AND a.seq<=:version AND a.role='assistant' ORDER BY a.seq
    """), dict(id=cid, version=version))
    history = [ModelMessage(role=role, content=value) for pair in rows
               for role, value in zip(("user","assistant"), pair)]
    if not cache_available:
        return history
    try:
        state.cache.setex(key, state.event_settings.history_ttl_seconds,
                          json.dumps([m.model_dump() for m in history]))
    except RedisError:
        pass
    return history


@router.post("/{cid}/runs", status_code=202)
def submit(cid: UUID, body: Prompt, request: Request, user: CurrentUser) -> RunAccepted:
    if not body.content.strip():
        raise HTTPException(422, "empty message")
    state = request.app.state
    store = state.run_store
    with store.engine.begin() as conn:
        chat = owned(conn, cid, user.id, lock=True)
        lock_chat(conn, cid, chat["version"])
        history = successful_history(conn, state, cid, user.id, chat["version"])
        system = state.event_settings.system_prompt
        if system:
            history.insert(0, ModelMessage(role="system", content=system))
        history.append(ModelMessage(role="user", content=body.content))
        try:
            snapshot = ContextManager().select(ModelRequest(
                messages=history, tools=create_default_registry().definitions()))
        except ModelError as exc:
            raise HTTPException(422, exc.code) from None
        seq = chat["version"] + 1
        record = _create_run(conn, RunInput(task="agent", payload={
            "messages": [m.model_dump() for m in snapshot.messages]
        }), user_id=user.id, conversation_id=cid, message_no=seq)
        conn.execute(text("""
            INSERT INTO messages(conversation_id,seq,role,content,run_id)
            VALUES (:id,:seq,'user',:content,:run)
        """), dict(id=cid, seq=seq, content=body.content, run=record.id))
        conn.execute(text("UPDATE conversations SET version=:seq WHERE id=:id"), dict(seq=seq,id=cid))
    store._notify(record)
    return RunAccepted(id=record.id)
