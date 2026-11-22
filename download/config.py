"""Constants shared by the download module."""

# Message types (Member 1's protocol table)
CHUNK_REQUEST = 6
CHUNK_DATA = 7
CHUNK_NOT_FOUND = 10

# Payload: file_id(8) + chunk_index(4), big-endian (Member 3's contract)
PAYLOAD_PREFIX_FMT = "!8sI"
PAYLOAD_PREFIX_LEN = 12

# Tuning
REQUEST_TIMEOUT = 3.0      # seconds to wait for one 64 KB chunk (about 57 fragments)
MAX_PARALLEL_TOTAL = 8     # worker threads
MAX_PER_PEER = 2           # simultaneous requests to a single peer
MAX_PEER_FAILS = 3         # consecutive failures before a peer is considered dead
MAX_ROUNDS = 2             # extra passes over all replicas (covers transient loss)