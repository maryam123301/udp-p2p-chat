"""Step 5: rebuild the file from chunks, verify it, save it safely."""
import hashlib
import os
import re
import tempfile
from typing import Dict

from .errors import IntegrityError
from .types import Manifest


_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}


def safe_filename(name: str) -> str:
    """The name comes from another peer's manifest, so never trust it as a path.

    Works the same on Windows and Linux (does not use os.path.basename, which
    treats 'a:' as a drive letter on Windows).
    """
    base = name.replace("\\", "/").split("/")[-1]
    base = re.sub(r'[<>:"|?*\x00-\x1f]', "_", base).strip(" .")
    if not base:
        return "downloaded.bin"
    if base.split(".")[0].upper() in _RESERVED:
        base = "_" + base
    return base


def assemble(manifest: Manifest, chunks: Dict[int, bytes]) -> bytes:
    """Whole-file check: every chunk present, right length, right SHA-256, right total size."""
    missing = [i for i in range(manifest.num_chunks) if i not in chunks]
    if missing:
        raise IntegrityError(f"missing chunks: {missing[:10]}")
    parts = []
    for i in range(manifest.num_chunks):
        c = chunks[i]
        if len(c) != manifest.chunk_len(i):
            raise IntegrityError(f"chunk {i}: wrong length")
        if hashlib.sha256(c).hexdigest() != manifest.hashes[i]:
            raise IntegrityError(f"chunk {i}: hash mismatch")
        parts.append(c)
    data = b"".join(parts)
    if len(data) != manifest.size:
        raise IntegrityError(f"size {len(data)} != manifest size {manifest.size}")
    return data


def save_file(manifest: Manifest, chunks: Dict[int, bytes], out_dir: str) -> str:
    """Verify, then write atomically (temp file + rename). Never overwrites an existing file."""
    data = assemble(manifest, chunks)
    os.makedirs(out_dir, exist_ok=True)
    name = safe_filename(manifest.name)
    stem, ext = os.path.splitext(name)
    path = os.path.join(out_dir, name)
    n = 1
    while os.path.exists(path):
        path = os.path.join(out_dir, f"{stem} ({n}){ext}")
        n += 1
    fd, tmp = tempfile.mkstemp(dir=out_dir, suffix=".part")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise
    return path