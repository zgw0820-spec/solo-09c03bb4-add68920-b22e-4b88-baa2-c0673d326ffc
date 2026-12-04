"""HTTP API for the HTTP/3 trailer (Content-Digest) two-section drill.

Mounted under ``/api/tail`` with its own page at ``/tail`` so the original
QPACK drill keeps working unchanged.
"""

from __future__ import annotations

import threading
from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from .tail_engine import TailSession
from .tail_samples import (
    BODY_CHUNK_COUNT,
    BODY_CHUNK_SIZE,
    BODY_SHA256_B64URL,
    BODY_SHA256_HEX,
    CONTENT_DIGEST_VALUE,
    DOWNLOAD_BODY,
    TAIL_SAMPLES,
)

router = APIRouter(prefix="/api/tail", tags=["tail-digest-drill"])

_sessions: dict[str, TailSession] = {}
_sessions_lock = threading.Lock()
_MAX_SESSIONS = 32

TAMPER_MODES = Literal["body", "digest", "missing_trailer"]


class TailSessionIn(BaseModel):
    cap: int = Field(default=2, ge=0, le=16)
    hold_encoder: bool = True
    hold_feedback: bool = False
    table_capacity: int = Field(default=4096, ge=64, le=65536)
    tamper: Literal["body", "digest", "missing_trailer"] | None = None


class TailGateIn(BaseModel):
    channel: Literal["encoder", "feedback"]
    held: bool


def _get_session(sid: str) -> TailSession:
    with _sessions_lock:
        sess = _sessions.get(sid)
    if sess is None:
        raise HTTPException(status_code=404, detail=f"tail session {sid} not found")
    return sess


@router.get("/samples")
def tail_samples() -> dict:
    return {
        "samples": [
            {
                "id": s.id,
                "stream_id": s.stream_id,
                "kind": s.kind,
                "title": s.title,
                "blurb": s.blurb,
                "header_fields": [[n, v] for n, v in s.header_fields],
                "trailer_fields": [[n, v] for n, v in s.trailer_fields],
                "has_body": s.has_body,
                "body_size": s.body_size,
                "body_chunks": len(s.body_chunks),
            }
            for s in TAIL_SAMPLES
        ],
        "body": {
            "size": len(DOWNLOAD_BODY),
            "chunk_size": BODY_CHUNK_SIZE,
            "chunk_count": BODY_CHUNK_COUNT,
            "sha256_hex": BODY_SHA256_HEX,
            "sha256_b64url": BODY_SHA256_B64URL,
            "content_digest": CONTENT_DIGEST_VALUE,
        },
    }


@router.post("/sessions")
def create_tail_session(body: TailSessionIn) -> dict:
    try:
        sess = TailSession(
            cap=body.cap,
            hold_encoder=body.hold_encoder,
            hold_feedback=body.hold_feedback,
            table_capacity=body.table_capacity,
            tamper=body.tamper,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    with _sessions_lock:
        _sessions[sess.id] = sess
        if len(_sessions) > _MAX_SESSIONS:
            for old_id in list(_sessions)[: len(_sessions) - _MAX_SESSIONS]:
                _sessions.pop(old_id, None)
    return sess.snapshot()


@router.get("/sessions/{sid}")
def get_tail_session(sid: str) -> dict:
    return _get_session(sid).snapshot()


@router.post("/sessions/{sid}/gate")
def set_tail_gate(sid: str, body: TailGateIn) -> dict:
    sess = _get_session(sid)
    try:
        return sess.set_gate(body.channel, body.held)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"{type(exc).__name__}: {exc}") from exc


@router.post("/sessions/{sid}/step")
def step_tail_session(sid: str) -> dict:
    sess = _get_session(sid)
    try:
        return sess.step()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"{type(exc).__name__}: {exc}") from exc


@router.post("/sessions/{sid}/run")
def run_tail_session(sid: str) -> dict:
    sess = _get_session(sid)
    try:
        return sess.run_until_idle()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"{type(exc).__name__}: {exc}") from exc
