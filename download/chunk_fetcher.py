import hashlib
import struct
import time
from typing import Optional, Tuple

from . import config
from .types import FetchResult, FetchStatus, Manifest


def _parse_reply(reply) -> Optional[Tuple[int, bytes]]:
    """Normalise whatever Member 1's request() returns into (msg_type, payload)."""
    if reply is None:
        return None
    if isinstance(reply, (tuple, list)) and len(reply) == 2:
        return int(reply[0]), bytes(reply[1])
    mt = getattr(reply, "msg_type", None)
    pl = getattr(reply, "payload", None)
    if mt is None or pl is None:
        raise ValueError(f"unrecognised reply object: {type(reply)!r}")
    return int(mt), bytes(pl)


def fetch_chunk(transport, peer: str, manifest: Manifest, idx: int,
                timeout: float = config.REQUEST_TIMEOUT) -> FetchResult:
    """Ask `peer` for chunk `idx` and verify it. Never raises; returns a FetchResult."""
    t0 = time.monotonic()

    def done(status: FetchStatus, data: Optional[bytes] = None) -> FetchResult:
        return FetchResult(status, peer, idx, data, time.monotonic() - t0)

    payload = struct.pack(config.PAYLOAD_PREFIX_FMT, bytes.fromhex(manifest.file_id), idx)
    try:
        parsed = _parse_reply(transport.request(peer, config.CHUNK_REQUEST, payload, timeout))
    except Exception:
        return done(FetchStatus.ERROR)

    if parsed is None:
        return done(FetchStatus.TIMEOUT)
    msg_type, body = parsed

    if msg_type == config.CHUNK_NOT_FOUND:
        return done(FetchStatus.NOT_FOUND)
    if msg_type != config.CHUNK_DATA or len(body) < config.PAYLOAD_PREFIX_LEN:
        return done(FetchStatus.BAD_HASH)

    fid, got_idx = struct.unpack(config.PAYLOAD_PREFIX_FMT, body[:config.PAYLOAD_PREFIX_LEN])
    data = body[config.PAYLOAD_PREFIX_LEN:]
    if fid.hex() != manifest.file_id or got_idx != idx:
        return done(FetchStatus.BAD_HASH)
    if len(data) != manifest.chunk_len(idx):
        return done(FetchStatus.BAD_HASH)
    if hashlib.sha256(data).hexdigest() != manifest.hashes[idx]:
        return done(FetchStatus.BAD_HASH)
    return done(FetchStatus.OK, data)