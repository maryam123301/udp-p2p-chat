"""Start ONE peer of the P2P chat / file-sharing app (real UDP).

Peer 1 (first one, nobody to join):
    python run_node.py --name peer1 --port 9001
Every other peer joins any peer that is already running:
    python run_node.py --name peer2 --port 9002 --join peer1@127.0.0.1:9001

On several computers use each computer's LAN IP:  --host 192.168.1.20
Commands: /files  /download <name>  /dlstats  /peers  /status  /msg  /history  /slow <ms>  /crash  /quit
"""
"""Start ONE peer of the P2P chat / file-sharing app (real UDP).

Peer 1 (first one, nobody to join):
    python run_node.py --name peer1 --port 9001
Every other peer joins any peer that is already running:
    python run_node.py --name peer2 --port 9002 --join peer1@127.0.0.1:9001

On several computers use each computer's LAN IP:  --host 192.168.1.20
Commands: /files  /download <name>  /dlstats  /peers  /status  /msg  /history  /slow <ms>  /crash  /quit
"""
import argparse
import os
import sys
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT, os.path.join(ROOT, "member3_storage"), os.path.join(ROOT, "member2_membership")):
    if p not in sys.path:
        sys.path.insert(0, p)

from node import Node, ensure_samples          # Member 2 (also wires Member 3 and Member 4)
from ids import make_peer_id                   # Member 3
from cli import run_cli                        # Member 2
from udp_transport import UdpTransport         # real UDP, built on Member 1's packet format


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True, help="peer name, e.g. peer1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--host", default="127.0.0.1", help="this computer's address that others can reach")
    ap.add_argument("--join", help="name@ip:port of a running peer")
    ap.add_argument("--min-peers", type=int, default=4, help="files are shared once this many peers are online")
    ap.add_argument("--key", default=None, help="shared secret; peers with a different/missing key are ignored")
    ap.add_argument("--loss", type=float, default=0.0, help="simulate packet loss (0.05 = 5%%) for experiments")
    ap.add_argument("--slow-ms", type=float, default=0.0,
                    help="slow-motion demo: wait this many ms before each packet sent (try 3)")
    a = ap.parse_args()

    pid = make_peer_id(a.name)
    tr = UdpTransport(pid, "0.0.0.0", a.port, loss=a.loss, send_delay=a.slow_ms / 1000.0, key=a.key)
    node = Node(a.name, tr, pid, (a.host, a.port), files=ensure_samples(a.name),
                min_seed_peers=a.min_peers)
    tr.addr_lookup = node.table.get_addr          # lets the transport find every peer in the table
    tr.start()
    node.start()
    print(f"{a.name} id={pid} listening on {a.host}:{a.port}")

    if a.join:
        bname, _, baddr = a.join.partition("@")
        bhost, _, bport = baddr.rpartition(":")
        bid = make_peer_id(bname)
        tr.add_peer(bid, (bhost, int(bport)))
        for attempt in range(5):
            if node.join(bid):
                print(f"joined {bname}; peers: {len(node.table.get_peers())}")
                break
            print("join failed, retrying...")
            time.sleep(1)
        else:
            print("could not join. Is the other peer running, and is --join correct?")
            return

    def crash(_):                                   # hard kill: no LEAVE message, like a real crash
        print("crashing now")
        os._exit(1)

    def slow(arg):                                  # /slow 3 = slow motion, /slow 0 = normal speed
        try:
            tr.send_delay = float(arg or 0) / 1000.0
            print(f"send delay = {tr.send_delay * 1000:.1f} ms per packet")
        except ValueError:
            print("Usage: /slow <milliseconds>")

    run_cli(node, extra={"/crash": crash, "/slow": slow})
    tr.close()


if __name__ == "__main__":
    main()