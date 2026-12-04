"""Two-section QPACK drill engine (response headers + Content-Digest trailers).

One :class:`TailSession` is one simulated HTTP/3 / QPACK connection where each
download request stream carries **two header sections**:

1. the response *header section* (首部) -- regular response headers;
2. the *trailer section* (尾字段) -- ``Content-Digest`` plus an artifact
   SHA-256, sent after the response body on the same stream.

All QPACK bytes come from the real ``pylsqpack`` codec pair.  On top of the
codec the engine models the HTTP/3 semantics the drill cares about:

* **body delivery is independent of header decoding** -- body chunks keep
  flowing (and are hashed) while the header section is blocked on missing
  encoder-stream bytes;
* **one pending block per stream** -- pylsqpack refuses a second
  ``feed_header`` for a stream whose first block is still blocked, so the
  trailer block is queued by the engine and only fed after the header section
  has been resumed; a trailer whose own table updates are still detained then
  blocks in turn (two-stage blocking on one stream);
* **one blocked-stream slot per stream** -- header and trailer of the same
  stream share a single slot regardless of how many sections are outstanding;
* **per-section Section Acknowledgment bookkeeping** -- every section gets its
  own ack; the ack of a header section is never credited to the trailer.
"""

from __future__ import annotations

import base64
import hashlib
import itertools
import re
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import pylsqpack

from . import qpack_wire as wire
from .tail_samples import TAIL_SAMPLES, TailSample

# Section kinds
HEADER = "header"
TRAILER = "trailer"

# Section / stream phases
PENDING = "pending"              # not encoded yet
WAIT_CAP = "wait_cap"            # encoder-side budget denied
BLOCKED = "blocked"              # decoder raised StreamBlocked
DECODED = "decoded"              # real decode finished
VERIFIED = "verified"            # decoded fields match the sample definition
FAILED = "failed"

# Body / verification status
BODY_WAITING = "waiting"
BODY_RECEIVING = "receiving"
BODY_COMPLETE = "complete"
DIGEST_PENDING = "pending"       # body complete, trailer not decoded yet
DIGEST_OK = "ok"
DIGEST_MISMATCH = "mismatch"
DIGEST_BAD_TRAILER = "bad_trailer"
DIGEST_MISSING = "missing_trailer"

_DIGEST_RE = re.compile(r"sha-256=:([A-Za-z0-9_-]+):")


def _b64url_decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


@dataclass
class SectionRuntime:
    """One QPACK header section (either the header or trailer section)."""

    sid: int
    kind: str
    expected: list[tuple[str, str]]
    phase: str = PENDING
    block: bytes = b""
    enc_data: bytes = b""
    block_bytes: int = 0
    enc_update_bytes: int = 0
    uses_dynamic: bool | None = None
    block_hex: str = ""
    enc_hex: str = ""
    feedback_hex: str = ""
    feedback_bytes: int = 0
    block_structure: dict[str, Any] | None = None
    enc_structure: list[dict[str, Any]] | None = None
    decoded: list[list[str]] | None = None
    verified: bool | None = None
    decode_order: int | None = None
    decoded_tick: int | None = None
    # Set when pylsqpack could not accept the block yet because the *other*
    # section of the same stream still occupies its single pending slot.
    awaiting_slot: bool = False
    # Encoding (which appends encoder-stream instructions) happens exactly once.
    prepared: bool = False
    # The encoder-stream bytes of this section are likewise enqueued once.
    enc_enqueued: bool = False
    # The block has already been handed to pylsqpack (or is queued for it);
    # prevents re-feeding / re-queueing the same block on later ticks.
    block_attempted: bool = False
    # Controller bookkeeping: this section occupies/occupied a blocked slot.
    slot_held: bool = False
    acked: bool = False
    ack_tick: int | None = None
    send_tick: int | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "phase": self.phase,
            "expected": [[n, v] for n, v in self.expected],
            "decoded": self.decoded,
            "verified": self.verified,
            "uses_dynamic": self.uses_dynamic,
            "block_bytes": self.block_bytes,
            "enc_update_bytes": self.enc_update_bytes,
            "feedback_bytes": self.feedback_bytes,
            "block_hex": self.block_hex,
            "enc_hex": self.enc_hex,
            "feedback_hex": self.feedback_hex,
            "block_structure": self.block_structure,
            "enc_structure": self.enc_structure,
            "decode_order": self.decode_order,
            "decoded_tick": self.decoded_tick,
            "send_tick": self.send_tick,
            "awaiting_slot": self.awaiting_slot,
            "slot_held": self.slot_held,
            "acked": self.acked,
            "ack_tick": self.ack_tick,
            "error": self.error,
        }


@dataclass
class BodyRuntime:
    total_chunks: int
    chunk_size: int
    delivered: int = 0
    delivered_bytes: int = 0
    hasher: Any = field(default_factory=hashlib.sha256)
    status: str = BODY_WAITING
    # What the running hash looks like after each delivered chunk.
    checksums: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_chunks": self.total_chunks,
            "chunk_size": self.chunk_size,
            "delivered_chunks": self.delivered,
            "delivered_bytes": self.delivered_bytes,
            "total_bytes": self.total_chunks * self.chunk_size,
            "status": self.status,
            "progress_pct": round(100 * self.delivered / max(1, self.total_chunks), 1),
            "running_sha256": self.hasher.hexdigest(),
            "checksums": list(self.checksums),
        }


@dataclass
class TailStreamRuntime:
    sample: TailSample
    sid: int
    header: SectionRuntime
    trailer: SectionRuntime | None
    body: BodyRuntime | None
    digest_status: str = DIGEST_PENDING
    digest_detail: str | None = None
    digest_expected: str | None = None
    digest_actual_hex: str | None = None
    trailer_suppressed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample.id,
            "sid": self.sid,
            "kind": self.sample.kind,
            "title": self.sample.title,
            "blurb": self.sample.blurb,
            "header": self.header.to_dict(),
            "trailer": self.trailer.to_dict() if self.trailer else None,
            "body": self.body.to_dict() if self.body else None,
            "digest_status": self.digest_status,
            "digest_detail": self.digest_detail,
            "digest_expected": self.digest_expected,
            "digest_actual_hex": self.digest_actual_hex,
            "trailer_suppressed": self.trailer_suppressed,
        }


class TailSession:
    """A simulated QPACK connection with two-section download streams."""

    def __init__(
        self,
        cap: int = 2,
        hold_encoder: bool = True,
        hold_feedback: bool = False,
        table_capacity: int = 4096,
        tamper: str | None = None,
    ) -> None:
        if not 0 <= cap <= 16:
            raise ValueError("cap must be between 0 and 16")
        if not 64 <= table_capacity <= 65536:
            raise ValueError("table_capacity must be between 64 and 65536")
        if tamper not in (None, "body", "digest", "missing_trailer"):
            raise ValueError(f"unknown tamper mode {tamper!r}")

        self.id = uuid.uuid4().hex[:8]
        self.cap = cap
        self.table_capacity = table_capacity
        self.tamper = tamper
        self.created_monotonic = time.monotonic()
        self.lock = threading.RLock()

        self.encoder = pylsqpack.Encoder()
        self.decoder = pylsqpack.Decoder(table_capacity, cap)
        tsu = self.encoder.apply_settings(table_capacity, cap)

        self.streams: dict[int, TailStreamRuntime] = {}
        self.order: list[int] = []
        for sample in TAIL_SAMPLES:
            header_rt = SectionRuntime(sample.stream_id, HEADER, list(sample.header_fields))
            trailer_rt = None
            body_rt = None
            if sample.trailer_fields:
                trailer_rt = SectionRuntime(sample.stream_id, TRAILER, list(sample.trailer_fields))
            if sample.has_body:
                body_rt = BodyRuntime(
                    total_chunks=len(sample.body_chunks),
                    chunk_size=len(sample.body_chunks[0]) if sample.body_chunks else 0,
                )
            rt = TailStreamRuntime(
                sample=sample,
                sid=sample.stream_id,
                header=header_rt,
                trailer=trailer_rt,
                body=body_rt,
            )
            self.streams[sample.stream_id] = rt
            self.order.append(sample.stream_id)

        self.enc_gate_held = bool(hold_encoder)
        self.fb_gate_held = bool(hold_feedback)
        self.enc_queue: list[dict[str, Any]] = []
        self.fb_queue: list[dict[str, Any]] = []
        self.chunks: list[dict[str, Any]] = []

        # Section blocks that are encoded and "on the wire" but pylsqpack cannot
        # accept yet because the same stream already has a pending block.
        self.pending_feed: dict[int, list[SectionRuntime]] = {sid: [] for sid in self.order}

        self.tick = 0
        self.last_action = "created"
        self.events: list[dict[str, Any]] = []
        self._in_encoder_pump = False

        # (sid, kind) of dynamic sections whose ack has not been delivered.
        self.outstanding: set[tuple[int, str]] = set()
        # Blocked-stream *slots*: one per stream, regardless of section count.
        self.slot_streams: set[int] = set()
        self.max_slot_usage = 0
        # Delivered Section Acks, kept per (sid, kind) so a header ack can never
        # be credited to the trailer section.
        self.ack_ledger: list[dict[str, Any]] = []
        self.insert_count_ack = 0

        self.decode_counter = 0
        self._chunk_ids = itertools.count(1)
        self._event_ids = itertools.count(1)
        self._enc_seq = 0
        self._fb_seq = 0

        self._add_event(
            "connection",
            f"模拟 HTTP/3 连接建立：MAX_BLOCKED_STREAMS={cap}、动态表容量 {table_capacity}B；"
            f"每条下载流含首部段与携带 Content-Digest 的尾字段段（同流两段）",
            level="info",
        )
        if tamper:
            self._add_event("verify", f"本轮注入故障模式：{tamper}", level="warn")

        if tsu:
            self._enqueue_encoder(
                tsu,
                label="Set Dynamic Table Capacity（动态表容量通告）",
                origin_sid=None,
                origin_kind=None,
                parse=self._safe_parse_encoder(tsu),
            )
        if not self.enc_gate_held:
            self._pump_encoder()
        if not self.fb_gate_held:
            self._pump_feedback()

    # ------------------------------------------------------------------ utils
    def _add_event(self, channel: str, message: str, level: str = "info", **detail: Any) -> dict[str, Any]:
        ev = {
            "id": next(self._event_ids),
            "tick": self.tick,
            "elapsed_ms": int((time.monotonic() - self.created_monotonic) * 1000),
            "channel": channel,
            "level": level,
            "message": message,
        }
        if detail:
            ev["detail"] = detail
        self.events.append(ev)
        return ev

    def _safe_parse_encoder(self, data: bytes) -> list[dict[str, Any]]:
        if not data:
            return []
        try:
            return wire.parse_encoder_stream(data)
        except wire.WireParseError:
            return []

    def _enqueue_encoder(
        self,
        data: bytes,
        label: str,
        origin_sid: int | None,
        origin_kind: str | None,
        parse: list[dict[str, Any]],
    ) -> dict[str, Any]:
        self._enc_seq += 1
        ch = {
            "id": next(self._chunk_ids),
            "channel": "encoder",
            "seq": self._enc_seq,
            "label": label,
            "data": data,
            "origin_sid": origin_sid,
            "origin_kind": origin_kind,
            "parse": parse,
            "delivered": False,
            "delivery_tick": None,
        }
        self.enc_queue.append(ch)
        self.chunks.append(ch)
        return ch

    def _enqueue_feedback(
        self,
        data: bytes,
        label: str,
        origin_sid: int,
        origin_kind: str,
        parse: list[dict[str, Any]],
    ) -> dict[str, Any]:
        self._fb_seq += 1
        ch = {
            "id": next(self._chunk_ids),
            "channel": "feedback",
            "seq": self._fb_seq,
            "label": label,
            "data": data,
            "origin_sid": origin_sid,
            "origin_kind": origin_kind,
            "parse": parse,
            "delivered": False,
            "delivery_tick": None,
        }
        self.fb_queue.append(ch)
        self.chunks.append(ch)
        return ch

    @property
    def slot_usage(self) -> int:
        """Blocked-stream slots currently rented: distinct streams only."""
        return len(self.slot_streams)

    def _record_slot_peak(self) -> None:
        self.max_slot_usage = max(self.max_slot_usage, self.slot_usage)

    # ------------------------------------------------------------------ gates
    def set_gate(self, channel: str, held: bool) -> dict[str, Any]:
        with self.lock:
            if channel == "encoder":
                changed = self.enc_gate_held != held
                self.enc_gate_held = held
                if changed:
                    self._add_event(
                        "gate",
                        f"编码流闸门 → {'扣住' if held else '放行'}；队列 {len(self.enc_queue)} 块 / "
                        f"{sum(len(c['data']) for c in self.enc_queue)}B",
                        level="gate",
                    )
                if not held:
                    self._pump_encoder()
            elif channel == "feedback":
                changed = self.fb_gate_held != held
                self.fb_gate_held = held
                if changed:
                    self._add_event(
                        "gate",
                        f"解码反馈闸门 → {'扣住' if held else '放行'}；队列 {len(self.fb_queue)} 块 / "
                        f"{sum(len(c['data']) for c in self.fb_queue)}B",
                        level="gate",
                    )
                if not held:
                    self._pump_feedback()
            else:
                raise ValueError(f"unknown channel {channel!r}")
            self.last_action = "gate"
            return self.snapshot()

    def _pump_encoder(self) -> None:
        """Deliver detained encoder-stream bytes, in strict FIFO order.

        pylsqpack rejects out-of-order encoder input, so chunks always leave
        the queue in the order they entered.  Every delivery may unblock one or
        more streams; each resumed section is decoded immediately and any block
        that waited for the stream's single pending slot is fed before any
        decoder feedback is drained -- the ls-qpack encoder rejects a Section
        Ack for a section whose block has not started processing yet.
        """
        self._in_encoder_pump = True
        try:
            while self.enc_queue and not self.enc_gate_held:
                ch = self.enc_queue.pop(0)
                ch["delivered"] = True
                ch["delivery_tick"] = self.tick
                self._add_event(
                    "encoder",
                    f"编码流下发 #{ch['seq']}「{ch['label']}」{len(ch['data'])}B"
                    f"（{ch['data'].hex()[:48]}{'…' if len(ch['data']) > 24 else ''}）",
                    level="enc",
                    chunk_id=ch["id"],
                )
                try:
                    unblocked = self.decoder.feed_encoder(ch["data"])
                except pylsqpack.EncoderStreamError as exc:
                    self._add_event("encoder", f"编码流被 pylsqpack 拒绝：{exc}", level="error")
                    raise
                if unblocked:
                    self._add_event(
                        "decoder",
                        f"编码流处理完成，pylsqpack 报告解除阻塞的流：{list(unblocked)}",
                        level="ok",
                        unblocked=list(unblocked),
                    )
                # Finish every unblocked stream (resume + any queued second section)
                # before touching feedback, so per-section acks reach the encoder in
                # an order its internal risk-stream accounting accepts: a header
                # ack is only sent once the trailer block has also been fed.
                for sid in unblocked:
                    self._resume_pending(sid)
                    self._try_pending_feed(sid)
                for sid in list(self.pending_feed):
                    self._try_pending_feed(sid)
        finally:
            self._in_encoder_pump = False
        # Feedback is drained only after all section processing settles.
        if not self.fb_gate_held and self.fb_queue:
            self._pump_feedback()

    def _pump_feedback(self) -> None:
        while self.fb_queue and not self.fb_gate_held:
            ch = self.fb_queue.pop(0)
            ch["delivered"] = True
            ch["delivery_tick"] = self.tick
            sid = ch["origin_sid"]
            kind = ch["origin_kind"]
            self._add_event(
                "feedback",
                f"反馈送达编码端 #{ch['seq']}（stream {sid} 的{self._section_cn(kind)}段）"
                f"{len(ch['data'])}B：{ch['data'].hex()} → {wire.feedback_summary(ch['parse'])}",
                level="ack",
                chunk_id=ch["id"],
            )
            try:
                self.encoder.feed_decoder(ch["data"])
            except pylsqpack.DecoderStreamError as exc:
                self._add_event("feedback", f"编码端拒绝反馈：{exc}", level="error")
                raise
            for ins in ch["parse"]:
                if ins["kind"] == "section_ack":
                    self._register_ack(sid, kind, ins["stream_id"])
                elif ins["kind"] == "insert_count_increment":
                    self.insert_count_ack += ins["increment"]
                elif ins["kind"] == "stream_cancellation":
                    self._add_event(
                        "feedback", f"收到 Stream Cancellation stream {ins['stream_id']}", level="warn"
                    )

    def _section_cn(self, kind: str) -> str:
        return "首部" if kind == HEADER else "尾字段"

    def _register_ack(self, sid: int, kind: str, wire_stream_id: int) -> None:
        """Book one Section Ack against the exact section that produced it."""
        rt = self.streams.get(sid)
        sec = rt.header if kind == HEADER else rt.trailer
        key = (sid, kind)
        if key not in self.outstanding:
            self._add_event(
                "feedback",
                f"注意：stream {sid} {self._section_cn(kind)}段的确认重复/提前到达，已忽略重复记账",
                level="warn",
            )
            return
        self.outstanding.discard(key)
        sec.acked = True
        sec.ack_tick = self.tick
        self.ack_ledger.append(
            {"sid": sid, "kind": kind, "tick": self.tick, "wire_stream_id": wire_stream_id}
        )
        # The stream's single slot is released only when it has no outstanding
        # dynamic section left (header ack alone must not free a trailer wait).
        if not any(k[0] == sid for k in self.outstanding):
            self.slot_streams.discard(sid)
        self._add_event(
            "cap",
            f"编码端逐段记账：stream {sid}（{rt.sample.id}）的{self._section_cn(kind)}段 Section Ack 已收"
            f"（线上 stream id={wire_stream_id}）；阻塞流名额 {self.slot_usage}/{self.cap}，"
            f"该流未确认段：{[k[1] for k in sorted(self.outstanding) if k[0] == sid] or '无'}",
            level="ack",
            sid=sid,
            kind=kind,
            slot_usage=self.slot_usage,
            ledger=list(self.ack_ledger),
        )
        self._record_slot_peak()

    # ------------------------------------------------------------- codec path
    def _classify_dynamic(self, block: bytes) -> bool:
        probe = pylsqpack.Decoder(self.table_capacity, 64)
        try:
            probe.feed_header(0, block)
            return False
        except pylsqpack.StreamBlocked:
            return True

    def _effective_fields(self, rt: TailStreamRuntime, sec: SectionRuntime) -> list[tuple[bytes, bytes]]:
        """Apply the configured fault injection when encoding a section."""
        fields = list(sec.expected)
        if self.tamper == "digest" and sec.kind == TRAILER:
            fields = [(n, self._corrupt_digest_value(n, v)) for n, v in fields]
        return [(n.encode("utf-8"), v.encode("utf-8")) for n, v in fields]

    @staticmethod
    def _corrupt_digest_value(name: str, value: str) -> str:
        if name == "content-digest":
            # Flip one base64url character so the structure stays valid but the
            # decoded digest differs.
            inner = value.split(":", 2)[1]
            flipped = ("A" if inner[0] != "A" else "B") + inner[1:]
            return value.replace(inner, flipped, 1)
        return value

    def _prepare(self, rt: TailStreamRuntime, sec: SectionRuntime) -> None:
        fields = self._effective_fields(rt, sec)
        enc_data, block = self.encoder.encode(rt.sid, fields)
        sec.enc_data = enc_data
        sec.block = block
        sec.block_bytes = len(block)
        sec.enc_update_bytes = len(enc_data)
        sec.block_hex = block.hex()
        sec.enc_hex = enc_data.hex()
        try:
            sec.block_structure = wire.parse_header_block(block)
        except wire.WireParseError as exc:
            sec.block_structure = {"parse_error": str(exc)}
        sec.enc_structure = self._safe_parse_encoder(enc_data)
        sec.uses_dynamic = self._classify_dynamic(block)
        self._add_event(
            "encode",
            f"编码 {rt.sample.id}（stream {rt.sid}）的{self._section_cn(sec.kind)}段：头块 {len(block)}B"
            f"（{'含动态表引用' if sec.uses_dynamic else '不依赖动态表'}），编码流表更新 {len(enc_data)}B",
            level="enc",
            sample_id=rt.sample.id,
            kind=sec.kind,
            block_bytes=len(block),
            enc_bytes=len(enc_data),
            uses_dynamic=sec.uses_dynamic,
        )

    def _budget_allows(self, rt: TailStreamRuntime, sec: SectionRuntime) -> bool:
        if self.cap <= 0:
            return True
        if rt.sid in self.slot_streams:
            # Same stream's second section reuses its one slot.
            return True
        if not sec.uses_dynamic:
            return True
        return self.slot_usage < self.cap

    def _transmit_section(self, rt: TailStreamRuntime, sec: SectionRuntime) -> str:
        """Put section artifacts on the wire and attempt the real decode."""
        if sec.enc_data and not sec.enc_enqueued:
            self._enqueue_encoder(
                sec.enc_data,
                f"{rt.sample.id} {self._section_cn(sec.kind)}段表更新指令",
                origin_sid=rt.sid,
                origin_kind=sec.kind,
                parse=sec.enc_structure or [],
            )
            sec.enc_enqueued = True
        sec.send_tick = self.tick
        if sec.uses_dynamic:
            self.outstanding.add((rt.sid, sec.kind))
            # One blocked-stream slot per stream: header and trailer share it.
            self.slot_streams.add(rt.sid)
            sec.slot_held = True
            self._record_slot_peak()
        if not self.enc_gate_held:
            self._pump_encoder()

        self._add_event(
            "stream",
            f"{self._section_cn(sec.kind)}段头块上线：{rt.sample.id} / stream {rt.sid}（{sec.block_bytes}B）"
            f"→ pylsqpack.Decoder.feed_header",
            level="stream",
            sample_id=rt.sample.id,
            kind=sec.kind,
        )
        return self._feed_or_queue(rt, sec)

    def _feed_or_queue(self, rt: TailStreamRuntime, sec: SectionRuntime) -> str:
        """Feed the block to pylsqpack, honoring its one-pending-block limit."""
        if sec.block_attempted:
            # Already inside pylsqpack (blocked) or in this engine's per-stream
            # pending queue; the block must not be handed over twice.
            return "already_pending"
        sec.block_attempted = True
        try:
            feedback, headers = self.decoder.feed_header(rt.sid, sec.block)
        except pylsqpack.StreamBlocked:
            sec.phase = BLOCKED
            self._add_event(
                "block",
                f"接收端解码 {rt.sample.id} 的{self._section_cn(sec.kind)}段时抛出 StreamBlocked："
                f"引用的动态表项尚未经编码流送达 → 该段阻塞等待（同流占用 1 个阻塞流名额）",
                level="block",
                sample_id=rt.sample.id,
                kind=sec.kind,
                slot_usage=self.slot_usage,
            )
            return "blocked"
        except ValueError as exc:
            # pylsqpack: "a header block for stream N already exists" -- the
            # other section of this stream still occupies the pending slot.
            sec.awaiting_slot = True
            self.pending_feed[rt.sid].append(sec)
            self._add_event(
                "block",
                f"{rt.sample.id} 的{self._section_cn(sec.kind)}段头块已到达，但同流首部段尚未解开："
                f"pylsqpack 每流同时只保留一个待解块（{exc}），尾字段块在引擎内排队，等待首部续解",
                level="block",
                sample_id=rt.sample.id,
                kind=sec.kind,
            )
            return "queued_pending_slot"
        except Exception as exc:  # pragma: no cover - surface real codec errors
            sec.phase = FAILED
            sec.error = f"{type(exc).__name__}: {exc}"
            self._add_event("decoder", f"{rt.sample.id} {sec.kind} 解码失败：{sec.error}", level="error")
            raise
        self._on_section_decoded(rt, sec, feedback, headers, resumed=False)
        return "decoded"

    def _resume_pending(self, sid: int) -> None:
        """pylsqpack reports the stream unblocked; resume the section on top."""
        rt = self.streams[sid]
        sec = self._current_pending_section(rt)
        if sec is None:
            return
        try:
            feedback, headers = self.decoder.resume_header(sid)
        except pylsqpack.StreamBlocked:
            sec.phase = BLOCKED
            self._add_event("block", f"stream {sid} resume 仍阻塞，继续等待编码流", level="warn")
            return
        except Exception as exc:  # pragma: no cover
            sec.phase = FAILED
            sec.error = f"{type(exc).__name__}: {exc}"
            self._add_event("decoder", f"stream {sid} resume 失败：{sec.error}", level="error")
            raise
        self._on_section_decoded(rt, sec, feedback, headers, resumed=True)

    def _current_pending_section(self, rt: TailStreamRuntime) -> SectionRuntime | None:
        if rt.header.phase == BLOCKED:
            return rt.header
        if rt.trailer is not None and rt.trailer.phase == BLOCKED:
            return rt.trailer
        return None

    def _try_pending_feed(self, sid: int) -> None:
        """Feed blocks that waited for the stream's single pending slot."""
        rt = self.streams[sid]
        queue = self.pending_feed[sid]
        while queue:
            sec = queue[0]
            # Only feed once no section of this stream is blocked/pending in pylsqpack.
            if self._current_pending_section(rt) is not None:
                return
            queue.pop(0)
            sec.awaiting_slot = False
            # Leaving the engine queue for a fresh pylsqpack hand-off.
            sec.block_attempted = False
            self._add_event(
                "decoder",
                f"同流首部段已解开，{rt.sample.id} 的{self._section_cn(sec.kind)}段块现在交给 pylsqpack",
                level="ok",
                sample_id=rt.sample.id,
                kind=sec.kind,
            )
            self._feed_or_queue(rt, sec)

    def _on_section_decoded(
        self,
        rt: TailStreamRuntime,
        sec: SectionRuntime,
        feedback: bytes,
        headers: list[tuple[bytes, bytes]],
        resumed: bool,
    ) -> None:
        decoded = [[k.decode("utf-8", "replace"), v.decode("utf-8", "replace")] for k, v in headers]
        sec.decoded = decoded
        sec.feedback_bytes = len(feedback)
        sec.feedback_hex = feedback.hex()
        self.decode_counter += 1
        sec.decode_order = self.decode_counter
        sec.decoded_tick = self.tick
        sec.phase = DECODED
        expected = [[n, v] for n, v in sec.expected]
        # Under digest tampering the trailer intentionally differs.
        if self.tamper == "digest" and sec.kind == TRAILER:
            sec.verified = True  # codec round-trip is faithful; digest check fails later
        else:
            sec.verified = decoded == expected
        if sec.verified:
            sec.phase = VERIFIED

        if feedback:
            try:
                fb_parse = wire.parse_feedback(feedback)
            except wire.WireParseError:
                fb_parse = []
            self._enqueue_feedback(
                feedback,
                f"{rt.sample.id} {self._section_cn(sec.kind)}段 Section Acknowledgment",
                origin_sid=rt.sid,
                origin_kind=sec.kind,
                parse=fb_parse,
            )
            self._add_event(
                "decoder",
                f"接收端{'续解' if resumed else '解出'} {rt.sample.id} 的{self._section_cn(sec.kind)}段"
                f"（解码序 #{sec.decode_order}）：{len(decoded)} 个字段，字段核对 "
                f"{'✓ 一致' if sec.verified else '✗ 不一致'}；反馈 {feedback.hex()}"
                f"（反馈闸门{'【扣住】排队' if self.fb_gate_held else '【放行】回送'}）",
                level="ok" if sec.verified else "error",
                sample_id=rt.sample.id,
                kind=sec.kind,
                feedback_hex=feedback.hex(),
            )
            if not self.fb_gate_held and not self._in_encoder_pump:
                self._pump_feedback()
        else:
            self._add_event(
                "decoder",
                f"接收端解出 {rt.sample.id} 的{self._section_cn(sec.kind)}段（解码序 #{sec.decode_order}）："
                f"{len(decoded)} 个字段，核对 {'✓ 一致' if sec.verified else '✗ 不一致'}；"
                f"该块不引用动态表，无 Section Ack",
                level="ok" if sec.verified else "error",
                sample_id=rt.sample.id,
                kind=sec.kind,
            )

        if sec.kind == TRAILER:
            self._evaluate_digest(rt)
        # A decoded section frees pylsqpack's per-stream pending slot.
        self._try_pending_feed(rt.sid)

    # ----------------------------------------------------------- body/digest
    def _deliver_body_chunk(self, rt: TailStreamRuntime) -> str:
        body = rt.body
        assert body is not None
        idx = body.delivered
        chunk = rt.sample.body_chunks[idx]
        if self.tamper == "body" and idx == 0:
            chunk = b"\x00" + chunk[1:]  # flip one byte of the first chunk
        body.hasher.update(chunk)
        body.delivered += 1
        body.delivered_bytes += len(chunk)
        body.status = BODY_RECEIVING
        body.checksums.append(body.hasher.hexdigest())
        self._add_event(
            "body",
            f"正文分块 {body.delivered}/{body.total_chunks} 到达 {rt.sample.id}（{len(chunk)}B）："
            f"不依赖首部解码，累计 SHA-256={body.hasher.hexdigest()[:16]}…",
            level="stream",
            sample_id=rt.sample.id,
            chunk=body.delivered,
        )
        if body.delivered >= body.total_chunks:
            body.status = BODY_COMPLETE
            self._add_event(
                "body",
                f"{rt.sample.id} 正文全部收齐（{body.delivered_bytes}B），等待尾字段 Content-Digest 核对",
                level="ok",
                sample_id=rt.sample.id,
            )
            self._evaluate_digest(rt)
        return "body_chunk"

    def _evaluate_digest(self, rt: TailStreamRuntime) -> None:
        """Pass only when the full body arrived AND the decoded digest matches."""
        if rt.sample.kind != "download" or rt.body is None or rt.trailer is None:
            return
        body = rt.body
        if body.status != BODY_COMPLETE:
            rt.digest_status = DIGEST_PENDING
            rt.digest_detail = "正文尚未收齐"
            return
        if rt.trailer_suppressed or rt.trailer.phase not in (DECODED, VERIFIED):
            rt.digest_status = DIGEST_PENDING
            rt.digest_detail = (
                "正文已收齐，但携带 Content-Digest 的尾字段尚未解出（首部未解开时尾字段不能交给校验）"
            )
            return
        decoded_trailers = dict(rt.trailer.decoded or [])
        digest_header = decoded_trailers.get("content-digest")
        rt.digest_actual_hex = body.hasher.hexdigest()
        if digest_header is None:
            rt.digest_status = DIGEST_BAD_TRAILER
            rt.digest_detail = "尾字段中没有 content-digest 字段"
            self._add_event("verify", f"{rt.sample.id} 校验失败：{rt.digest_detail}", level="error")
            return
        match = _DIGEST_RE.search(digest_header)
        if not match:
            rt.digest_status = DIGEST_BAD_TRAILER
            rt.digest_detail = f"Content-Digest 格式无法解析：{digest_header!r}"
            self._add_event("verify", f"{rt.sample.id} 校验失败：{rt.digest_detail}", level="error")
            return
        rt.digest_expected = digest_header
        try:
            want = _b64url_decode(match.group(1))
        except Exception as exc:  # pragma: no cover - defensive
            rt.digest_status = DIGEST_BAD_TRAILER
            rt.digest_detail = f"Content-Digest base64url 解码失败：{exc}"
            self._add_event("verify", f"{rt.sample.id} 校验失败：{rt.digest_detail}", level="error")
            return
        got = bytes.fromhex(rt.digest_actual_hex)
        if want == got:
            rt.digest_status = DIGEST_OK
            rt.digest_detail = "正文 SHA-256 与尾字段 Content-Digest 完全一致"
            self._add_event(
                "verify",
                f"✅ {rt.sample.id} 校验通过：正文 {body.delivered_bytes}B 的 SHA-256 "
                f"{rt.digest_actual_hex} 与解出的 Content-Digest 一致",
                level="ok",
                sample_id=rt.sample.id,
            )
        else:
            rt.digest_status = DIGEST_MISMATCH
            rt.digest_detail = (
                f"摘要不符：尾字段声明 {match.group(1)}，正文实算 {rt.digest_actual_hex}"
            )
            self._add_event(
                "verify",
                f"❌ {rt.sample.id} 摘要不符，校验报错：{rt.digest_detail}",
                level="error",
                sample_id=rt.sample.id,
            )

    # --------------------------------------------------------------- scheduler
    def step(self) -> dict[str, Any]:
        with self.lock:
            self.tick += 1
            if not self.enc_gate_held:
                self._pump_encoder()
            if not self.fb_gate_held:
                self._pump_feedback()

            action = self._schedule_one()
            self.last_action = action or "idle"
            self._record_slot_peak()
            return self.snapshot()

    def _schedule_one(self) -> str | None:
        for sid in self.order:
            rt = self.streams[sid]
            h, t = rt.header, rt.trailer

            # 1) Header section.
            action = self._advance_section(rt, h, gate_ready=True)
            if action:
                return action

            # 2) Body streams independently of header decoding; it starts as
            #    soon as the header block is on the wire.
            if rt.body is not None and rt.body.delivered < rt.body.total_chunks and h.send_tick is not None:
                return self._deliver_body_chunk(rt)

            # 3) Trailer section.  The block is put on the wire as soon as the
            #    header block has been sent; pylsqpack then refuses it while the
            #    header still occupies the stream's single pending slot, so the
            #    engine queues it and only feeds it after the header resumes.
            if t is not None and t.phase in (PENDING, WAIT_CAP) and h.send_tick is not None:
                if self.tamper == "missing_trailer":
                    t.phase = FAILED
                    rt.trailer_suppressed = True
                    self._add_event(
                        "verify",
                        f"{rt.sample.id} 的尾字段在网络中丢失（故障注入 missing_trailer）："
                        f"正文即使收齐也只能显示「待校验」",
                        level="warn",
                        sample_id=rt.sample.id,
                    )
                    rt.digest_status = DIGEST_MISSING
                    rt.digest_detail = "缺尾字段：Content-Digest 未到达，无法核对摘要"
                    return "trailer_missing"
                # Encoding happens regardless of the gate; the hand-off to
                # pylsqpack waits until the header frees the per-stream slot.
                gate_ready = h.phase in (DECODED, VERIFIED) or bool(t.block)
                action = self._advance_section(rt, t, gate_ready=gate_ready)
                if action:
                    return action
            # No progress possible on this stream right now: fall through to the
            # next stream instead of stalling the whole connection behind it.

        return None

    def _advance_section(
        self, rt: TailStreamRuntime, sec: SectionRuntime, gate_ready: bool
    ) -> str | None:
        """Prepare/admit/transmit one section, or park it on the cap budget.

        ``gate_ready`` is False while the section must wait on another section
        of the same stream (trailer waiting for the header's pending slot).
        Encoding never depends on the gate: the trailer block is produced and
        put on the wire, and pylsqpack's one-pending-block limit then queues it.
        """
        if sec.phase not in (PENDING, WAIT_CAP):
            return None
        if not sec.prepared:
            self._prepare(rt, sec)
            sec.prepared = True
        if not gate_ready:
            return None
        if not self._budget_allows(rt, sec):
            if sec.phase != WAIT_CAP:
                sec.phase = WAIT_CAP
                self._add_event(
                    "cap",
                    f"编码端流控拦截 {rt.sample.id} 的{self._section_cn(sec.kind)}段：动态引用需要阻塞流名额，"
                    f"当前名额 {self.slot_usage}/{self.cap}（同流两段最多占一个名额），排队等 Section Ack",
                    level="cap",
                    sample_id=rt.sample.id,
                    kind=sec.kind,
                )
            return "cap_deferred"
        sec.phase = PENDING
        action = self._transmit_section(rt, sec)
        # A block already inside pylsqpack / the per-stream pending queue makes
        # no new progress; let the scheduler move on to later streams.
        if action == "already_pending":
            return None
        return action

    def run_until_idle(self, max_steps: int = 128) -> dict[str, Any]:
        for _ in range(max_steps):
            self.step()
            if self.last_action == "idle":
                break
        return self.snapshot()

    # -------------------------------------------------------------- snapshot
    def status(self) -> str:
        if self._is_done():
            return "done"
        if self.tick == 0:
            return "ready"
        if self.last_action == "idle":
            return "settled"
        return "active"

    def _is_done(self) -> bool:
        for rt in self.streams.values():
            if rt.header.phase not in (DECODED, VERIFIED, FAILED):
                return False
            if rt.trailer is not None and not rt.trailer_suppressed:
                if rt.trailer.phase not in (DECODED, VERIFIED, FAILED):
                    return False
            if rt.body is not None and rt.body.status != BODY_COMPLETE:
                return False
        return True

    def all_digest_ok(self) -> bool:
        return all(
            rt.digest_status == DIGEST_OK
            for rt in self.streams.values()
            if rt.sample.kind == "download"
        )

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "id": self.id,
                "cap": self.cap,
                "table_capacity": self.table_capacity,
                "tamper": self.tamper,
                "tick": self.tick,
                "status": self.status(),
                "last_action": self.last_action,
                "slot_usage": self.slot_usage,
                "max_slot_usage": self.max_slot_usage,
                "outstanding": [{"sid": s, "kind": k} for s, k in sorted(self.outstanding)],
                "slot_streams": sorted(self.slot_streams),
                "ack_ledger": list(self.ack_ledger),
                "insert_count_ack": self.insert_count_ack,
                "gates": {
                    "encoder": {
                        "held": self.enc_gate_held,
                        "queue_chunks": len(self.enc_queue),
                        "queue_bytes": sum(len(c["data"]) for c in self.enc_queue),
                    },
                    "feedback": {
                        "held": self.fb_gate_held,
                        "queue_chunks": len(self.fb_queue),
                        "queue_bytes": sum(len(c["data"]) for c in self.fb_queue),
                    },
                },
                "streams": [self.streams[sid].to_dict() for sid in self.order],
                "order": list(self.order),
                "chunks": [
                    {
                        "id": c["id"],
                        "channel": c["channel"],
                        "seq": c["seq"],
                        "label": c["label"],
                        "bytes": len(c["data"]),
                        "hex": c["data"].hex(),
                        "origin_sid": c["origin_sid"],
                        "origin_kind": c["origin_kind"],
                        "delivered": c["delivered"],
                        "delivery_tick": c["delivery_tick"],
                        "parse": c["parse"],
                    }
                    for c in self.chunks
                ],
                "events": list(self.events),
                "all_digest_ok": self.all_digest_ok(),
                "digest_summary": {
                    rt.sample.id: rt.digest_status
                    for rt in self.streams.values()
                    if rt.sample.kind == "download"
                },
            }
