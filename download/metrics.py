"""Step 6: turn DownloadStats into the numbers the report graphs need."""
import csv
import os
from typing import Dict, List, Optional

from .types import DownloadStats, Manifest


def summarize(stats: DownloadStats, manifest: Manifest) -> Dict[str, float]:
    """One row of results for a finished download."""
    elapsed = stats.elapsed
    mb = manifest.size / (1024 * 1024)
    return {
        "elapsed_s": round(elapsed, 4),
        "size_mb": round(mb, 3),
        "throughput_mb_s": round(mb / elapsed, 3) if elapsed > 0 else 0.0,
        "chunks_ok": stats.chunks_ok,
        "timeouts": stats.timeouts,
        "not_found": stats.not_found,
        "bad_hash": stats.bad_hash,
        "errors": stats.errors,
        "failovers": stats.failovers,
        "sources_used": len(stats.bytes_by_peer),
        "dead_peers": len(stats.dead_peers),
    }


def recovery_metrics(stats: DownloadStats, kill_time: float, peer: str) -> Dict[str, Optional[float]]:
    """Recovery after a source is killed. kill_time must come from time.monotonic().

    detect_s            : kill -> peer marked dead by the scheduler
    finish_after_kill_s : kill -> download finished (the 'recovery time')
    """
    detected = next((t for t, p in stats.dead_peers if p == peer), None)
    return {
        "detect_s": round(detected - kill_time, 4) if detected is not None else None,
        "finish_after_kill_s": round(stats.finished - kill_time, 4) if stats.finished else None,
    }


def write_csv(path: str, rows: List[Dict]) -> None:
    """Write rows (list of dicts, same keys) to a CSV file."""
    if not rows:
        raise ValueError("no rows to write")
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)