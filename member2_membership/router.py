# router.py (Member 2)
# One transport has ONE message handler. The router registers itself once and
# sends each message type to the right module.
# Member 3's StorageService calls router.on_message(handler); that handler
# becomes the default for every type nobody else claimed (CHUNK_*).

class MessageRouter:
    def __init__(self, transport):
        self.t = transport
        self._routes = {}
        self._default = None
        transport.on_message(self._handle)

    def route(self, msg_type, handler):
        self._routes[msg_type] = handler

    def on_message(self, handler):          # used by Member 3's StorageService
        self._default = handler

    def _handle(self, sender, msg_type, payload, req_id):
        h = self._routes.get(msg_type) or self._default
        return h(sender, msg_type, payload, req_id) if h else None

    # everything else goes straight to the real transport
    def __getattr__(self, name):
        return getattr(self.t, name)