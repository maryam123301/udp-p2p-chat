# UDP-Based Peer-to-Peer Group Chat and File Sharing

**EC-330 Computer Networks – Semester Project**
National University of Sciences and Technology, CoEME (DCE-46-A)
Course instructor: Dr. Muhammad Umer Farooq · Lab instructor: Mam Ayesha Khanum

| Member | Part |
|---|---|
| Eman Rashid | Reliable transport over UDP and the packet format; project report |
| Rimsha Nadeem | Membership (join, leave, failure detection) and chat |
| Maryam Zafar | Distributed storage (chunks, copies) and the web dashboard |
| Tehreem Asif | Parallel download, failover, integrity check, real UDP transport, integration, security option |

Links: [GitHub repository](https://github.com/maryam123301/udp-p2p-chat) · demo video: `vedio+pics.zip` · web console: `p2p_chat_console.zip`

---

## 1. What is this project?

A chat and file-sharing program that runs on **UDP** with **no central server**. Every peer runs the same code and
every peer is both a client and a server.

UDP is fast but it does not promise anything: a packet can be lost, repeated, or arrive late.
So we built the missing parts ourselves: sequence numbers, acknowledgements (ACKs), a sliding window and re-sending.

### What it can do

- **4 or more peers**, no server. A new peer joins through any one running peer.
- **Group chat** and **private messages**. A late joiner gets the earlier chat history.
- **Reliable data over UDP** (our own ACKs, sliding window, retransmission, ordering, duplicate removal).
- **File sharing:** files are cut into **64 KB chunks**. Every chunk is stored on **2 peers**, and no peer holds a whole file.
- **Parallel download:** one file is downloaded from several peers at the same time.
- **Fault tolerance:** if a peer crashes during a download, the download switches to the other copy and still finishes.
- **Integrity:** every chunk and the final file are checked with SHA-256.
- **Re-replication:** when a peer leaves or crashes, the others copy the lost chunks again.
- **Security option:** `--key` makes peers ignore any packet that does not carry the group key's tag.
- **Web console:** a browser page to control four peers (inside `p2p_chat_console.zip`).

---

## Requirements checklist and bonus points

**Required by the project statement**

| Requirement | Done | Where |
|---|---|---|
| At least 4 peers, no central server | Yes | `run_node.py`, `member2_membership/` |
| Reliable UDP (own ACKs, retransmission, ordering) | Yes | `udp_transport.py`, `packet.py`, `transport.py` |
| Group chat | Yes | `member2_membership/chat.py` |
| Files split into chunks, every chunk on at least 2 peers, no peer holds a whole file | Yes | `member3_storage/` (64 KB chunks, 2 owners) |
| At least 2 shared files of 2 MB or more | Yes | 8 sample files of 2.5 MB and 3 MB |
| Multi-source parallel download | Yes | `download/` |
| Fault tolerance: a peer killed during a download, the download still finishes | Yes | `download/scheduler.py`, `/crash` demo |
| Documented protocol, report, code, run instructions | Yes | Section 8, the report, this README |

**Bonus points (beyond the requirements)**

**1. Network security (made by Tehreem)**
- `--key`: a 16-byte HMAC-SHA256 tag on every datagram. Peers with a wrong or missing key are ignored, so an outsider (Trudy) cannot fake a sender, change packets, join the group or request files.
- In the web console: encryption of every datagram with a key made from the group passphrase.
- An **attack lab** in the web console and a wrong-key test show unencrypted, changed and wrong-key datagrams being rejected.
- The limits are listed honestly in section 9.

**2. Web dashboard (made by Maryam)**
- A browser page with 8 tabs: Dashboard, Group Chat, Peers, File Sharing, Downloads, Chunks, Network, Security.
- It shows live peers, shared files, chunk copies, download progress with failover events, packet logs and retransmission counts.
- It has buttons for Join, Leave, Crash, packet loss and slow motion, so the demo can be done from the browser.
- It controls the peers only; the peers still talk to each other over UDP.

**Smaller bonus features** (the report calls these optional ideas that are present in a basic form)
- Private messages (`/msg`) and chat history for late joiners.
- Automatic re-replication of chunks when a peer leaves or crashes.
- Hash check of every chunk and of the whole file, with a safe save.
- Test controls (`/slow`, `/crash`, simulated loss) and experiment graphs.

---

## 2. How it works (big picture)

```
 You type a command (run_node.py / cli.py)   or   the web page (bridge.py)
                     |
                  node.py          <- connects all the parts
      +--------------+---------------+------------------+
 membership.py     chat.py       storage_service.py    download/
 peer_table.py                   storage_manager.py   (parallel download)
      +--------------+---------------+------------------+
                  router.py        <- sends each message to the right part
                     |
               udp_transport.py    <- reliable UDP: fragments, ACKs, window, retransmission
                     |
                  packet.py        <- the 40-byte header
                     |
                UDP socket (ports 9001-9004)
```

Every message has a type number in its header. `router.py` hands it to the part that asked for that type.

---

## 3. Requirements

- **Python 3.9 or newer** (tested on 3.12 and 3.13). Windows was used for the demos; Linux was used for extra checks.
- **Only the Python standard library** is needed to run the application.
- `matplotlib` is needed only to redraw the experiment graphs: `pip install matplotlib`
- Network: UDP ports 9001–9004 (peers), HTTP ports 8001–8004 (web console only).

---

## 4. Project files

| Path | What it is | By |
|---|---|---|
| `packet.py` | 40-byte header, `encode_packet()`, `decode_packet()` | Eman |
| `transport.py`, `sender.py`, `receiver.py` | First reliable sender/receiver (stop-and-wait, then sliding window) | Eman |
| `fragmentation.py`, `reassembly.py`, `file_sender.py`, `file_receiver.py` | Standalone reliable file transfer | Eman |
| `sender_before_sliding.py` | Earlier stop-and-wait version, kept for comparison | Eman |
| `member2_membership/` | `peer_table.py`, `membership.py`, `chat.py`, `router.py`, `node.py`, `cli.py`, tests, experiments | Rimsha |
| `member3_storage/` | `chunker.py`, `placement.py`, `chunk_store.py`, `storage_manager.py`, `storage_service.py`, `make_samples.py`, tests, experiment | Maryam |
| `download/` | Parallel download package: `scheduler.py`, `chunk_fetcher.py`, `downloader.py`, `reassembler.py`, `service.py`, `api.py`, `metrics.py`, `config.py`, `errors.py`, `types.py` | Tehreem |
| `udp_transport.py` | The real UDP transport used by the whole application (request/reply, fragments, ACKs, window, optional key) | Tehreem |
| `run_node.py` | Starts one peer | Tehreem |
| `test_udp_transport.py`, `test_auth.py`, `integration_test_real_udp.py` | Tests of the real transport, the key option, and 4 real peers with a crash | Tehreem |
| `tests/`, `experiments/`, `results/` | Download tests, simulated experiments and their graphs | Tehreem |
| `p2p_chat_console.zip` | Web console (`bridge.py`, `web/index.html`, `start_demo.py`) | Maryam |
| `vedio+pics.zip` | Demo video and pictures | Maryam |

---

## 5. How to run

Open a terminal **in the project folder** (the folder that contains `run_node.py`). In VS Code, open the folder and press `` Ctrl+` ``.
Use **one terminal per peer** and paste **one command per terminal**.

### 5.1 Four peers on one computer

Start peer1 first and wait 3 to 5 seconds.

```
python run_node.py --name peer1 --port 9001
python run_node.py --name peer2 --port 9002 --join peer1@127.0.0.1:9001
python run_node.py --name peer3 --port 9003 --join peer1@127.0.0.1:9001
python run_node.py --name peer4 --port 9004 --join peer1@127.0.0.1:9001
```

Each peer creates 2 sample files (2.5 MB and 3 MB). When 4 peers are online, the files are cut into chunks and spread over the peers.
Wait about 30 seconds, then type `/status` in any peer. When `total_chunks` is above 0, the files are shared.

`--join name@ip:port` is only used to enter the group. After that, no peer is special.

### 5.2 With the group key (security option)

Add the **same** `--key` to every command:

```
python run_node.py --name peer1 --port 9001 --key mygroupsecret
python run_node.py --name peer2 --port 9002 --join peer1@127.0.0.1:9001 --key mygroupsecret
```

A peer with a different key (or no key) is ignored by the others. It prints `could not join`. See section 9.

### 5.3 Web console

Extract `p2p_chat_console.zip`, open a terminal in its `backend` folder and run:

```
python start_demo.py
```

It starts peer1 to peer4 and opens `http://localhost:8001`. The page has 8 tabs: Dashboard, Group Chat, Peers, File Sharing, Downloads, Chunks, Network, Security.
The page only controls the peers. The peers still talk to each other over UDP.

---

## 6. Commands inside a peer

| Command | What it does |
|---|---|
| any text | Sends a chat message to everyone |
| `/msg <peer> <text>` | Private message |
| `/peers` | Who is online |
| `/files` | Shared files (name, size) |
| `/download <name>` | Download a file, for example `/download peer2_b.bin` |
| `/dlstats` | Time, sources, failovers, timeouts, bad hashes of the last download |
| `/status` | Which chunks this peer stores |
| `/history` | Last chat messages |
| `/slow <ms>` | Test option: wait this long before each packet sent (slow motion) |
| `/crash` | Test option: stop this peer suddenly, like a real crash |
| `/quit` | Leave the group normally |

Downloaded files are saved in `downloads/<peer name>/`. The file appears only when the download is complete (it is first written as a temporary `.part` file and then renamed).

---

## 7. Demo: kill a peer during a download

1. Start 4 peers (section 5.1) and wait about 30 seconds.
2. Type `/slow 20` in **all 4** terminals. A bigger number makes the download slower, so there is time to crash a peer.
3. In peer1 type `/download peer2_b.bin`.
4. Within 2 to 3 seconds type `/crash` in peer3.
5. In peer1 type `/dlstats`.

Expected: the file is saved, `failovers` is above 0, `bad hashes` is 0 and `dead peers` is 1.

Result of our run (3.0 MB file, 40 ms delay, one source crashed):
`3.0 MB in 12.16 s, 2 sources, 5 failovers, 4 timeouts, 0 bad hashes, dead peers: 1`

---

## 8. How the main parts work

### Packet header (40 bytes, big-endian, `packet.py`)

| Field | Bytes | Meaning |
|---|---|---|
| Magic | 2 | Always `P2` |
| Version | 1 | 1 |
| Message type | 1 | See the table below |
| Flags | 2 | Bit value 1 = needs an ACK |
| Header length | 2 | 40 |
| Sender ID | 8 | First 8 bytes of SHA-256 of the peer name |
| Session ID | 4 | Random number for each run |
| Stream ID | 4 | One stream per message |
| Sequence number | 4 | Fragment number, starts at 1 |
| ACK number | 4 | Next fragment expected |
| ACK bitmap | 4 | Which of the next 32 fragments are already received |
| Payload length | 2 | Bytes after the header |
| Reserved | 2 | Must be 0 |

A datagram is at most 1200 bytes (payload at most 1160), so it stays below a normal Ethernet MTU and is not split by IP.
A packet with a wrong magic, version, length or reserved field is rejected.

### Message types

| Code | Name | Use |
|---|---|---|
| 1 | JOIN | Ask to join the group |
| 2 | LEAVE | Leaving normally |
| 3 | HEARTBEAT | I am still alive |
| 4 | CHAT | Group or private message |
| 5 | ACK | Acknowledgement |
| 6 | CHUNK_REQUEST | Ask for one chunk |
| 7 | CHUNK_DATA | Return the chunk |
| 8 | WELCOME | Reply to JOIN (peers, files, chat history) |
| 9 | CHUNK_STORE | Give a peer a chunk to keep |
| 10 | CHUNK_NOT_FOUND | The peer does not have it |

The numbers are only names for the types. Chunk requests carry the file ID (8 bytes) and the chunk index (4 bytes); chunk data adds the chunk bytes after them.

### Reliable UDP (`udp_transport.py`)

- Each message is cut into fragments of 1153 bytes (a 64 KB chunk needs 57 fragments).
- Up to **16 fragments** can be on the way at once (sliding window).
- The receiver sends an ACK with the next fragment it expects and a **32-bit bitmap** of later fragments it already has (selective ACK).
- A fragment without an ACK for **250 ms** is sent again, at most **12** times. A normal send gives up after 8 seconds.
- Repeated fragments are ignored; fragments that arrive early are kept until the message is complete.
- Heartbeats and LEAVE are sent once without ACK, because a late heartbeat is useless.

### Membership (`member2_membership/`)

HEARTBEAT every 1 second. A peer silent for 4 seconds is removed. LEAVE removes a peer at once.
The WELCOME reply gives a new peer the member list, the file list and the chat history, so no server is needed.

### Storage (`member3_storage/`)

Files are cut into 64 KB chunks; each chunk gets a SHA-256 hash in a **manifest**.
The two owners of a chunk are chosen by **rendezvous hashing**: every peer is scored with SHA-256 of `peer|file|index` and the two highest win.
All peers calculate the same owners without asking anyone. After a join or leave, owners are recalculated and missing chunks are copied again.

### Download (`download/`)

- A scheduler gives chunks to **8 worker threads**, at most **2 requests per peer**.
- It starts with the chunks that have the **fewest owners** and picks the **least loaded** peer.
- A request that fails or times out (3 s) goes to the other owner. A peer with **3 failures in a row** is treated as dead for that download. Each chunk gets up to **2 extra rounds** before the download is reported as failed.
- Every reply is checked: file ID, chunk index, length and SHA-256. The finished file is checked again and saved with a temporary file plus rename, so a half file never has the final name.

---

## 9. Security

| Option | What it does |
|---|---|
| `--key <secret>` (command line) | Adds a **16-byte HMAC-SHA256 tag** to every datagram. A datagram with a wrong or missing tag is dropped and counted. This stops outsiders: they cannot fake a sender, change packets, join the group or request files. |
| Web console | Goes further: it also encrypts each datagram with a key made from the passphrase (PBKDF2) and our own HMAC-based stream cipher. This is for learning, not a replacement for AES-GCM. |

Test it yourself (5 terminals): start peer1 to peer4 with `--key mygroupsecret`, then start a fifth with a wrong key:

```
python run_node.py --name trudy --port 9005 --join peer1@127.0.0.1:9001 --key wrong
```

It prints `join failed, retrying...` and then `could not join`. `python show_auth.py` (if present) or `python test_auth.py` shows the same in code.

**What this does not protect against:** one shared key means anyone who has the key is trusted and can pretend to be any peer. Traffic is not encrypted in the command-line mode. A recorded packet can be replayed. The file list (manifest) is trusted from group members. The chunk hash check still stops tampered chunk data.

---

## 10. Libraries used (and what we wrote ourselves)

Our teacher asked us not to use libraries that do the main work. Everything below is the Python **standard library** and does only a small, standard job.
The real work (reliability, fragmentation, ACKs, window, retransmission, membership, placement, scheduling, failover, reassembly) is our own code.

| Library | What it does for us | Does it do the main work? | Replacement |
|---|---|---|---|
| `socket` | Sends and receives one UDP datagram | No. It gives no ordering, no delivery guarantee, no resend. All of that is ours. | **None possible.** A socket is the operating system's door to the network. UDP programming needs it. |
| `hashlib` | SHA-256 fingerprint of bytes | No. We decide what to hash, what to compare with and what to do on a mismatch. | `mysha.py` below |
| `hmac` | The 16-byte security tag | No. We decide the tag layout and what to drop. | `mysha.py` below (`hmac_sha256`, `same_bytes`) |
| `struct` | Packs numbers into bytes for the header | No. We designed the header. | `int.to_bytes()` / `int.from_bytes()` (see below) |
| `threading`, `queue`, `concurrent.futures` | Run things at the same time, pass items between threads | No. Our own scheduler and window logic use them. | Not replaced (language basics) |
| `json` | Text format for join, welcome, heartbeat and chat messages | No | Not replaced |
| `os`, `shutil`, `tempfile` | Files and folders, atomic save with `os.replace` | No | Not replaced |
| `time`, `random`, `secrets` | Clock, timers, random IDs | No | Not replaced |
| `argparse`, `sys`, `re`, `itertools`, `collections`, `dataclasses`, `enum`, `typing`, `math`, `statistics`, `csv` | Small helpers (options, data classes, counting, simple statistics) | No | Not replaced |
| `importlib`, `pkgutil` | In `member2_membership/node.py` only: finds `DownloadService` inside the `download/` package | No. It is only a loading trick. | Direct import: `from download.service import DownloadService` |
| `unittest` | Test runner | No | Not replaced |
| `matplotlib` | Draws the experiment graphs only (not needed to run the application) | No | Not replaced |

The web console adds a small HTTP server and a browser page on top. It does not do any UDP work.

### Optional replacement code: SHA-256, HMAC and comparison written by hand

This code gives the same answers as `hashlib` and `hmac`. We checked it against the standard library on many sizes (including 0, 55, 56, 63, 64, 65, 1000 and 65,536 bytes).
It is **slower** (about 0.12 s for one 64 KB chunk in our test), which is fine for the demo, so the project uses `hashlib` and `hmac` by default.

Save this as `mysha.py` in the project folder:

```python
"""SHA-256 written by hand (FIPS 180-4). Same output as hashlib.sha256."""

def _primes(n):
    out, c = [], 2
    while len(out) < n:
        if all(c % p for p in out):
            out.append(c)
        c += 1
    return out

def _iroot(x, k):                      # integer k-th root (no float error)
    lo, hi = 0, 1 << 70
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if mid ** k <= x: lo = mid
        else: hi = mid - 1
    return lo

def _frac32(p, k):                     # first 32 bits of fractional part of p**(1/k)
    return _iroot(p << (32 * k), k) & 0xFFFFFFFF

_H0 = [_frac32(p, 2) for p in _primes(8)]
_K = [_frac32(p, 3) for p in _primes(64)]
_M = 0xFFFFFFFF

def _rotr(x, n):
    return ((x >> n) | (x << (32 - n))) & _M

def sha256_hex(data: bytes) -> str:
    h = list(_H0)
    bitlen = len(data) * 8
    data += b"\x80" + b"\x00" * ((55 - len(data)) % 64) + bitlen.to_bytes(8, "big")
    for i in range(0, len(data), 64):
        w = [int.from_bytes(data[i + j:i + j + 4], "big") for j in range(0, 64, 4)]
        for t in range(16, 64):
            s0 = _rotr(w[t-15], 7) ^ _rotr(w[t-15], 18) ^ (w[t-15] >> 3)
            s1 = _rotr(w[t-2], 17) ^ _rotr(w[t-2], 19) ^ (w[t-2] >> 10)
            w.append((w[t-16] + s0 + w[t-7] + s1) & _M)
        a, b, c, d, e, f, g, hh = h
        for t in range(64):
            S1 = _rotr(e, 6) ^ _rotr(e, 11) ^ _rotr(e, 25)
            ch = (e & f) ^ (~e & _M & g)
            t1 = (hh + S1 + ch + _K[t] + w[t]) & _M
            S0 = _rotr(a, 2) ^ _rotr(a, 13) ^ _rotr(a, 22)
            mj = (a & b) ^ (a & c) ^ (b & c)
            t2 = (S0 + mj) & _M
            hh, g, f, e, d, c, b, a = g, f, e, (d + t1) & _M, c, b, a, (t1 + t2) & _M
        h = [(x + y) & _M for x, y in zip(h, [a, b, c, d, e, f, g, hh])]
    return "".join(f"{x:08x}" for x in h)


def sha256_digest(data: bytes) -> bytes:
    """Same as hashlib.sha256(data).digest()"""
    return bytes.fromhex(sha256_hex(data))


def hmac_sha256(key: bytes, msg: bytes) -> bytes:
    """Same as hmac.new(key, msg, hashlib.sha256).digest()"""
    if len(key) > 64:
        key = sha256_digest(key)
    key = key.ljust(64, b"\x00")
    inner = sha256_digest(bytes(b ^ 0x36 for b in key) + msg)
    return sha256_digest(bytes(b ^ 0x5C for b in key) + inner)


def same_bytes(a: bytes, b: bytes) -> bool:
    """Same as hmac.compare_digest(a, b): compares every byte, so timing leaks nothing."""
    if len(a) != len(b):
        return False
    diff = 0
    for x, y in zip(a, b):
        diff |= x ^ y
    return diff == 0
```

**How to switch** (only if it is required):

1. Search the project for `hashlib` and `hmac` (in VS Code: `Ctrl+Shift+F`).
2. Add `from mysha import sha256_hex, sha256_digest, hmac_sha256, same_bytes` at the top of each file that uses them.
3. Replace the calls:

| Standard library call | Replacement |
|---|---|
| `hashlib.sha256(x).hexdigest()` | `sha256_hex(x)` |
| `hashlib.sha256(x).digest()` | `sha256_digest(x)` |
| `hmac.new(key, data, hashlib.sha256).digest()` | `hmac_sha256(key, data)` |
| `hmac.compare_digest(a, b)` | `same_bytes(a, b)` |

If a file builds a hash in pieces (`h = hashlib.sha256(); h.update(a); h.update(b)`), join the pieces first and call `sha256_hex(a + b)`.
After switching, run all tests again (section 11).

### `struct` without the library (example)

```python
# struct.pack("!I", 1234)            ->  b'\x00\x00\x04\xd2'
n = 1234
data = n.to_bytes(4, "big")           # same bytes
back = int.from_bytes(data, "big")    # same as struct.unpack("!I", data)[0]
```

---

## 11. Tests

All tests run from the project folder unless a `cd` is shown.

**Transport (Eman)**
```
python test_packet.py
python test_ack_validation.py
python test_out_of_order.py
python test_receiver_window.py
python test_multiple_loss.py
python test_ack_loss_batches.py
```
`test_file.py` and `test_file_transfer.py` need a sample file.

**Real UDP transport, key option and 4 real peers (Tehreem)**
```
python test_udp_transport.py
python test_auth.py
python integration_test_real_udp.py
python integration_test_real_udp.py --loss 0.05
```
The last two start 4 real peers, crash one during a download and check that the file is identical. `--loss 0.05` simulates 5% packet loss.

**Download module (Tehreem)**
```
python -m unittest discover -s tests
```

**Membership and chat (Rimsha)**
```
cd member2_membership
python test_peer_table.py
python test_membership.py
python test_chat.py
python test_integration.py
```

**Storage (Maryam)**
```
cd member3_storage
python make_samples.py
python test_storage.py
python test_service.py
python test_status.py
python test_messages.py
python test_edge.py
```

**Experiments and graphs**
```
python -m experiments.run_experiments
python -m experiments.plot_results
```
The download graphs are drawn from a simulated network and need `matplotlib`.

### Results

| Test | Result |
|---|---|
| Transport tests (Eman) | Passed |
| `test_udp_transport.py` | 11 tests passed |
| Membership and storage tests | Passed |
| Download tests (`tests/`) | All passed |
| `integration_test_real_udp.py` | Passed: file identical after a source was killed |
| Wrong key | Refused (`could not join`) |
| Unencrypted or changed datagram (web console) | Rejected |
| 5%, 10%, 20% loss | All 9 downloads correct |
| Duplicated and delayed datagrams | File correct |
| SHA-256 of whole file | Same as the original in all 13 downloads |

**Effect of packet loss** (2.5 MB download, mean of 3 runs, simulated loss):

| Loss | Time (s) | Retransmissions | SHA-256 match |
|---|---|---|---|
| 0% | 0.05 | 0 | 3 of 3 |
| 5% | 2.36 | 81 | 3 of 3 |
| 10% | 3.35 | 152 | 3 of 3 |
| 20% | 5.69 | 380 | 3 of 3 |

Time grows with loss because every lost fragment waits about 250 ms before it is sent again.

**Simulated experiments (not real network):** download time fell from about 1.06 s with 1 source to about 0.22 s with 5 or 6 sources; a killed source was detected in about 0.52 s with a 0.5 s timeout.

---

## 12. Problems and fixes

| Problem | What to do |
|---|---|
| `can't open file 'run_node.py'` | The terminal is in the wrong folder. `cd` into the project folder first. |
| Peers do not see each other | Start peer1 first and wait 3 to 5 seconds; check that `--join` has the right name, address and port. |
| Pasted all 4 commands into one terminal | Use exactly one command per terminal. |
| `/status` shows 0 chunks | Wait about 30 seconds until 4 peers are online. |
| `Download failed: no shared file matches` | Type a real file name from `/files`, not `<file>`. |
| The download finishes before you can crash a peer | Use `/slow 20` (or a bigger number) in all peers, or download a 3 MB file. |
| A peer says `could not join` | The peer is not running, `--join` is wrong, or the `--key` differs. |

---

## 13. Known limits

- The timeout is fixed (no round-trip-time estimate) and there is no congestion control.
- Every peer knows every other peer (full mesh), which only suits small groups.
- Each chunk has 2 copies: if both owners fail at the same time, or a peer is stopped before the files have spread, chunks can be lost.
- Extra chunk copies are never deleted, so a peer's chunk count can grow after many joins and leaves.
- One shared key: anyone with the key is trusted; chunks are not encrypted on disk; replay is not fully handled.
- A chat message missing for 3 seconds is skipped. A slow computer can cause a false "peer left".
- Some retransmissions (1.7% to 4.9%) were seen in the web demo even with no simulated loss; the cause was not measured.
- The experiment graphs come from a simulated network.

### Future work

Round-trip-time based timeout and congestion control · removing extra copies · AES-GCM with a key per peer · automatic discovery and better scaling (for example a DHT) · tests on separate computers.

---

## 14. References

UDP (RFC 768) · RFC 8085 (UDP usage guidelines) · TCP (RFC 9293) and RFC 6298 (retransmission timer) · selective acknowledgement (RFC 2018) · Chord · BitTorrent · The Google File System · SHA-256 (FIPS 180-4) · HMAC (RFC 2104) · Kurose and Ross, *Computer Networking*. The full list is in the project report.
