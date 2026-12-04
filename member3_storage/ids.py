# ids.py
# Peer ID format: 16 hex characters (8 bytes), same as the header Sender ID.
import hashlib


def make_peer_id(name: str) -> str:
    """Make a 16-hex-char (8-byte) peer ID from a name. Handy for tests."""
    return hashlib.sha256(name.encode()).hexdigest()[:16]


def id_to_int(peer_id: str) -> int:
    """Peer ID string -> integer, for the header's Sender ID field (Q, 8 bytes)."""
    return int(peer_id, 16)


def int_to_id(n: int) -> str:
    """Header's Sender ID integer -> peer ID string."""
    return f"{n:016x}"