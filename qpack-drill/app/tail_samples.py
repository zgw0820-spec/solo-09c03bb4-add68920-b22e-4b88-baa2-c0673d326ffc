"""Fixed samples for the HTTP/3 trailer (Content-Digest) drill.

One simulated HTTP/3 connection carries:

* **T1..T3** -- three artifact-download *responses* on three request streams.
  Each response has **two QPACK header sections on the same stream**: the
  regular response header section (首部) and a trailer section (尾字段)
  carrying ``Content-Digest`` (RFC 9530, ``sha-256`` digest of the body,
  base64url without padding).
* **M2** -- one short manifest response (header section only) whose fields the
  QPACK static table can decode, so it still decodes while download streams are
  blocked.

The body is a deterministic byte string split into fixed chunks; the drill
engine hashes the chunks as they are "received" and compares the result with
the digest decoded from the trailer section.
"""

from __future__ import annotations

import base64
import hashlib
from dataclasses import dataclass, field

ARTIFACT_ID = "gsb-solo-baseline-4e6b0859-466e-42dc-9e21-196caad690bc"
GATEWAY_TRACE = "4f8a2c1d9b6e4f0a8c3d7e2b1a0f9c55"

# Deterministic body: 4 chunks of 512 bytes (2048 B total).
BODY_CHUNK_SIZE = 512
BODY_CHUNK_COUNT = 4


def _build_body() -> bytes:
    parts = []
    for i in range(BODY_CHUNK_COUNT):
        line = f"artifact-payload chunk={i:02d} stream=download\n".encode("utf-8")
        parts.append(line.ljust(BODY_CHUNK_SIZE, b"."))
    return b"".join(parts)


DOWNLOAD_BODY: bytes = _build_body()
BODY_SHA256_HEX = hashlib.sha256(DOWNLOAD_BODY).hexdigest()
BODY_SHA256_B64URL = base64.urlsafe_b64encode(
    hashlib.sha256(DOWNLOAD_BODY).digest()
).rstrip(b"=").decode("ascii")
CONTENT_DIGEST_VALUE = f"sha-256=:{BODY_SHA256_B64URL}:"


def download_headers() -> list[tuple[str, str]]:
    """The response header section shared by all three downloads."""
    return [
        (":status", "200"),
        ("content-type", "application/vnd.artifact+tar.gz"),
        ("content-length", str(len(DOWNLOAD_BODY))),
        ("x-artifact-id", ARTIFACT_ID),
        ("x-gateway-route", "artifact-gateway/cn-east-1/edge-07"),
        ("x-gateway-trace-id", GATEWAY_TRACE),
    ]


def download_trailers() -> list[tuple[str, str]]:
    """The trailer section shared by all three downloads (RFC 9530)."""
    return [
        ("content-digest", CONTENT_DIGEST_VALUE),
        ("x-artifact-sha256", BODY_SHA256_HEX),
    ]


MANIFEST_HEADERS: list[tuple[str, str]] = [
    (":status", "200"),
    ("content-type", "application/json"),
    ("cache-control", "no-store"),
    ("content-length", "409"),
]


@dataclass(frozen=True)
class TailSample:
    id: str
    stream_id: int
    kind: str  # "download" | "manifest"
    title: str
    blurb: str
    header_fields: tuple[tuple[str, str], ...]
    trailer_fields: tuple[tuple[str, str], ...] = ()
    has_body: bool = False
    body_chunks: tuple[bytes, ...] = field(default_factory=tuple)

    @property
    def body_size(self) -> int:
        return sum(len(c) for c in self.body_chunks)

    def codec_headers(self) -> list[tuple[bytes, bytes]]:
        return [(n.encode("utf-8"), v.encode("utf-8")) for n, v in self.header_fields]

    def codec_trailers(self) -> list[tuple[bytes, bytes]]:
        return [(n.encode("utf-8"), v.encode("utf-8")) for n, v in self.trailer_fields]


def _body_chunks() -> tuple[bytes, ...]:
    return tuple(
        DOWNLOAD_BODY[i : i + BODY_CHUNK_SIZE]
        for i in range(0, len(DOWNLOAD_BODY), BODY_CHUNK_SIZE)
    )


def _build_tail_samples() -> list[TailSample]:
    chunks = _body_chunks()
    samples: list[TailSample] = []
    for rank, sid in enumerate((1, 3, 5)):
        if rank == 0:
            title = "下载 T1（长头首次出现 · 预热动态表）"
            blurb = (
                "首部与尾字段第一次出现：pylsqpack 写成自包含字面量块，接收端无需动态表即可解；"
                "同时为后续重复下载建好动态表项。"
            )
        else:
            title = f"下载 T{rank + 1}（重复下载 · 首部与尾字段都引用动态表）"
            blurb = (
                "同流两段都只剩动态表引用：缺表项时首部先阻塞，放行后续解；尾字段块要等首部解开才能"
                "喂给 pylsqpack（每流同时只允许一个待解块），且尾字段自身的表更新到达后才能解出。"
            )
        samples.append(
            TailSample(
                id=f"T{rank + 1}",
                stream_id=sid,
                kind="download",
                title=title,
                blurb=blurb,
                header_fields=tuple(download_headers()),
                trailer_fields=tuple(download_trailers()),
                has_body=True,
                body_chunks=chunks,
            )
        )
    samples.append(
        TailSample(
            id="M2",
            stream_id=7,
            kind="manifest",
            title="清单 M2（仅首部 · 静态表可解）",
            blurb="4 个短头全部可由静态表满足，下载流阻塞期间照常解码，用于对照。",
            header_fields=tuple(MANIFEST_HEADERS),
        )
    )
    return samples


TAIL_SAMPLES: list[TailSample] = _build_tail_samples()
TAIL_DOWNLOAD_IDS = [s.id for s in TAIL_SAMPLES if s.kind == "download"]
