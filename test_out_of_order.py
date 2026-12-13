
import socket
import secrets
import time

from packet import (
    encode_packet,
    CHAT,
    FLAG_NEEDS_ACK
)


SENDER_ID = 101

SESSION_ID = secrets.randbits(32)

RECEIVER = ("127.0.0.1", 5001)

sock = socket.socket(
    socket.AF_INET,
    socket.SOCK_DGRAM
)

sock.bind(("0.0.0.0", 0))

messages = [
    (1, "First message"),
    (3, "Third message"),
    (2, "Second message")
]

print("Out-of-order test started")

try:

    for sequence, message in messages:

        packet = encode_packet(
            msg_type=CHAT,
            sender_id=SENDER_ID,
            session_id=SESSION_ID,
            stream_id=1,
            seq_num=sequence,
            ack_num=0,
            ack_bitmap=0,
            payload=message.encode("utf-8"),
            flags=FLAG_NEEDS_ACK
        )

        sock.sendto(packet, RECEIVER)

        print("Sent sequence:", sequence)

        time.sleep(0.5)

    print("\nAll test packets sent.")

finally:

    sock.close()
