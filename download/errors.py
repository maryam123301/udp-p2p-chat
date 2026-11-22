class DownloadError(Exception):
    """Base class for all download failures."""

class ManifestError(DownloadError):
    """Manifest is missing fields or inconsistent."""

class ChunkUnavailable(DownloadError):
    """No replica could supply a valid copy of a chunk."""

class IntegrityError(DownloadError):
    """Whole-file hash/size check failed after reassembly."""