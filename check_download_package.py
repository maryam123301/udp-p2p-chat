"""Completeness check for the download/ package (Member 4).
Run from the project root:   python check_download_package.py
Does not use tests/ or other members' code."""
import importlib
import os
import py_compile
import struct
import sys
import tempfile
import hashlib

sys.path.insert(0, os.getcwd())
FILES = ["__init__", "config", "errors", "types", "scheduler", "chunk_fetcher", "downloader",
         "reassembler", "api", "metrics", "service"]
EXPECTED = {
    "config": ["CHUNK_REQUEST", "CHUNK_DATA", "CHUNK_NOT_FOUND", "PAYLOAD_PREFIX_FMT", "PAYLOAD_PREFIX_LEN",
               "REQUEST_TIMEOUT", "MAX_PARALLEL_TOTAL", "MAX_PER_PEER", "MAX_PEER_FAILS", "MAX_ROUNDS"],
    "errors": ["DownloadError", "ManifestError", "ChunkUnavailable", "IntegrityError"],
    "types": ["Manifest", "FetchStatus", "FetchResult", "DownloadStats"],
    "scheduler": ["ChunkScheduler"],
    "chunk_fetcher": ["fetch_chunk"],
    "downloader": ["ParallelDownloader"],
    "reassembler": ["safe_filename", "assemble", "save_file"],
    "api": ["DownloadReport", "download_file"],
    "metrics": ["summarize", "recovery_metrics", "write_csv"],
    "service": ["DownloadService", "FileNotFound", "AmbiguousFile"],
}
METHODS = {
    ("types", "Manifest"): ["from_dict", "chunk_len"],
    ("types", "DownloadStats"): ["start", "stop", "elapsed", "record", "record_failover", "record_dead_peer"],
    ("scheduler", "ChunkScheduler"): ["next_task", "report", "update_peers", "is_finished", "is_complete",
                                      "failed_chunks", "done_count", "dead_peers"],
    ("downloader", "ParallelDownloader"): ["download", "update_peers", "cancel"],
    ("service", "DownloadService"): ["on_peers_changed", "attach", "list_files", "find", "download",
                                     "handle_command"],
}
problems = []


def check(cond, msg):
    if not cond:
        problems.append(msg)


# 1. files exist, not empty, compile
for f in FILES:
    p = os.path.join("download", f + ".py")
    if not os.path.isfile(p):
        problems.append(f"MISSING FILE: {p}")
        continue
    if f != "__init__" and os.path.getsize(p) < 200:
        problems.append(f"FILE LOOKS EMPTY/TRUNCATED: {p} ({os.path.getsize(p)} bytes)")
    try:
        py_compile.compile(p, doraise=True)
    except py_compile.PyCompileError as e:
        problems.append(f"SYNTAX/INDENTATION ERROR in {p}: {e.msg.strip().splitlines()[-1]}")

# 2. every expected name and method is present
mods = {}
if not problems:
    for name, attrs in EXPECTED.items():
        try:
            mods[name] = importlib.import_module("download." + name)
        except Exception as e:
            problems.append(f"CANNOT IMPORT download.{name}: {e!r}")
            continue
        for a in attrs:
            check(hasattr(mods[name], a), f"download/{name}.py is missing '{a}'")
    for (mod, cls), meths in METHODS.items():
        if mod in mods and hasattr(mods[mod], cls):
            for m in meths:
                check(hasattr(getattr(mods[mod], cls), m), f"download/{mod}.py: {cls} is missing '{m}'")

# 3. contract values
if "config" in mods:
    c = mods["config"]
    check((c.CHUNK_REQUEST, c.CHUNK_DATA, c.CHUNK_NOT_FOUND) == (6, 7, 10), "message type numbers must be 6, 7, 10")
    check(c.PAYLOAD_PREFIX_FMT == "!8sI" and struct.calcsize(c.PAYLOAD_PREFIX_FMT) == c.PAYLOAD_PREFIX_LEN == 12,
          "payload prefix must be '!8sI' = 12 bytes")

# 4. end-to-end smoke test using only download/ (dead + corrupt peers, strict placement,
#    membership list that does NOT contain our own id)
if not problems:
    from download.service import DownloadService
    from download import config
    CS = 64 * 1024
    data = b"".join(bytes([i + 1]) * CS for i in range(9)) + b"\xee" * 1234
    chunks = [data[i:i + CS] for i in range(0, len(data), CS)]
    md = {"file_id": "a3f91c0d22b8e714", "name": "smoke.bin", "size": len(data), "chunk_size": CS,
          "num_chunks": len(chunks), "hashes": [hashlib.sha256(x).hexdigest() for x in chunks]}
    peers = [f"{i:016x}" for i in range(1, 7)]
    me = peers[0]
    modes = {peers[2]: "dead", peers[4]: "corrupt"}

    def owners(fid, idx, ps):
        ps = sorted(ps)
        return [ps[idx % len(ps)], ps[(idx + 1) % len(ps)]]

    def request(peer, mt, payload, timeout):
        fid, idx = struct.unpack("!8sI", payload)
        if peer not in owners(None, idx, peers):      # a real peer only holds chunks placed on it
            return (config.CHUNK_NOT_FOUND, payload)
        mode = modes.get(peer, "ok")
        if mode == "dead":
            return None
        d = chunks[idx] if mode == "ok" else b"\x00" + chunks[idx][1:]
        return (config.CHUNK_DATA, payload + d)

    with tempfile.TemporaryDirectory() as tmp:
        svc = DownloadService(request, lambda: [p for p in peers if p != me],
                              lambda: {md["file_id"]: md}, owners, me, tmp)
        out = svc.handle_command("/download smoke.bin")
        check(out and out.startswith("Saved"), f"smoke download failed: {out}")
        try:
            with open(os.path.join(tmp, "smoke.bin"), "rb") as f:
                check(f.read() == data, "smoke download: saved file differs from original")
        except OSError as e:
            problems.append(f"smoke download: file not saved ({e})")
    from download.reassembler import safe_filename
    check(safe_filename("a:b?.txt") == "a_b_.txt", "safe_filename is the OLD version (fix from Step 5 not applied)")

print()
if problems:
    print("NOT COMPLETE. Fix these:")
    for p in problems:
        print("  -", p)
    sys.exit(1)
print("ALL GOOD: 11 files present, compile, every function/class/method exists,")
print("contract values correct, and a full download with a dead + corrupt peer succeeded.")