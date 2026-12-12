# messages.py
# Payload layouts (the part after the 40-byte header).
# Byte order: big-endian (!), same as the header.
#
# CHUNK_STORE      : file_id(8) | chunk_index(4) | data
# CHUNK_REQUEST    : file_id(8) | chunk_index(4)
# CHUNK_DATA       : file_id(8) | chunk_index(4) | data
# CHUNK_NOT_FOUND  : file_id(8) | chunk_index(4)
# MANIFEST (inside WELCOME): JSON bytes

import struct
import json

_HDR = struct.Struct("!8sI")      # 12 bytes
_HDR_SIZE = _HDR.size


def _pack_head(file_id: str, idx: int) -> bytes:
    return _HDR.pack(bytes.fromhex(file_id), idx)


def _unpack_head(payload: bytes):
    if len(payload) < _HDR_SIZE:
        raise ValueError("payload too short")
    fid, idx = _HDR.unpack(payload[:_HDR_SIZE])
    return fid.hex(), idx


# ---- CHUNK_REQUEST / CHUNK_NOT_FOUND (head only) ----
def pack_chunk_request(file_id, idx):
    return _pack_head(file_id, idx)

def unpack_chunk_request(payload):
    return _unpack_head(payload)

pack_chunk_not_found = pack_chunk_request
unpack_chunk_not_found = unpack_chunk_request


# ---- CHUNK_STORE / CHUNK_DATA (head + data) ----
def pack_chunk_data(file_id, idx, data: bytes):
    return _pack_head(file_id, idx) + data

def unpack_chunk_data(payload):
    fid, idx = _unpack_head(payload)
    return fid, idx, payload[_HDR_SIZE:]

pack_chunk_store = pack_chunk_data
unpack_chunk_store = unpack_chunk_data


# ---- Manifest (for WELCOME) ----
def pack_manifest(manifest: dict) -> bytes:
    return json.dumps(manifest, separators=(",", ":")).encode()

def unpack_manifest(payload: bytes) -> dict:
    return json.loads(payload.decode())