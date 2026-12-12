# cli.py (Member 2) - command line interface
import json
import threading

HELP = """Commands:
  <text>              send to the whole group
  /msg <peer> <text>  private message (peer = name or id prefix)
  /peers              who is online
  /files              shared files
  /download <file>    download a file (name or id)
  /dlstats            statistics of the last download
  /status             which chunks I store
  /history            last chat messages
  /help  /quit"""


def run_cli(node, extra=None):
    extra = extra or {}
    print(HELP)
    while True:
        try:
            line = input().strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not line:
            continue
        if not line.startswith("/"):
            node.chat.send(line)
            continue
        cmd, _, rest = line.partition(" ")
        if cmd == "/quit":
            break
        elif cmd == "/help":
            print(HELP)
        elif cmd == "/peers":
            for p in node.table.get_peers():
                me = " (me)" if p == node.id else ""
                print(f"  {node.table.get_name(p) or '?':10} {p}  {node.table.get_addr(p)}{me}")
        elif cmd == "/msg":
            to, _, text = rest.partition(" ")
            if not to or not text:
                print("Usage: /msg <peer> <text>")
            elif node.chat.send_private(to, text) is None:
                print("No such peer (use /peers)")
        elif cmd == "/status":
            print(json.dumps(node.storage.status(), indent=2))
        elif cmd == "/history":
            for m in node.chat.get_history()["msgs"][-20:]:
                print(f"  {m.get('name') or m['from'][:6]}: {m['text']}")
        elif cmd == "/download":
            threading.Thread(target=lambda: print(node.download.handle_command(line)),
                             daemon=True).start()          # chat keeps working meanwhile
        elif cmd in ("/files", "/dlstats"):
            print(node.download.handle_command(line))
        elif cmd in extra:
            extra[cmd](rest)
        else:
            print("Unknown command. /help")
    node.leave()