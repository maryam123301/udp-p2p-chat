"""Step 5: one-call entry point the CLI / integration code will use."""
from dataclasses import dataclass
from typing import Callable, Iterable, Optional, Union

from . import config
from .downloader import ParallelDownloader
from .reassembler import save_file
from .scheduler import OwnersFn
from .types import DownloadStats, Manifest


@dataclass
class DownloadReport:
    path: str
    manifest: Manifest
    stats: DownloadStats
    downloader: ParallelDownloader


def download_file(
    transport,
    manifest: Union[Manifest, dict],
    peers: Iterable[str],
    owners_fn: OwnersFn,
    out_dir: str,
    my_id: Optional[str] = None,
    max_workers: int = config.MAX_PARALLEL_TOTAL,
    timeout: float = config.REQUEST_TIMEOUT,
    on_progress: Optional[Callable[[int, int], None]] = None,
) -> DownloadReport:
    """Download, verify and save one file. Raises ChunkUnavailable or IntegrityError on failure."""
    m = manifest if isinstance(manifest, Manifest) else Manifest.from_dict(manifest)
    d = ParallelDownloader(transport, m, peers, owners_fn, my_id=my_id,
                           max_workers=max_workers, timeout=timeout, on_progress=on_progress)
    chunks = d.download()
    path = save_file(m, chunks, out_dir)
    return DownloadReport(path, m, d.stats, d)