
import socket

from transport import ReliableReceiver
from packet import (
    encode_packet,
    CHAT,
    FLAG_NEEDS_ACK
)


# =====================================
# TEST CONFIGURATION
# =====================================

MY_ID = 202
SENDER_ID = 101

SESSION_ID = 12345
STREAM_ID = 1

WINDOW_SIZE = 4


# =====================================
# CREATE RECEIVER
# =====================================

sock = socket.socket(
    socket.AF_INET,
    socket.SOCK_DGRAM
)

sock.bind(("127.0.0.1", 0))

receiver = ReliableReceiver(
    sock=sock,
    my_id=MY_ID,
    window_size=WINDOW_SIZE
)

sender_address = ("127.0.0.1", 5002)


# =====================================
# PACKET CREATION
# =====================================

def create_packet(seq):

    return encode_packet(
        msg_type=CHAT,
        flags=FLAG_NEEDS_ACK,
        sender_id=SENDER_ID,
        session_id=SESSION_ID,
        stream_id=STREAM_ID,
        seq_num=seq,
        ack_num=0,
        ack_bitmap=0,
        payload=("Message " + str(seq)).encode("utf-8")
    )


# =====================================
# TEST 1: OUTSIDE WINDOW
# =====================================

print("\nTEST 1: Packet outside receiver window")

# Initially expected = 1
# Window size = 4
# Allowed sequence numbers: 1, 2, 3, 4

receiver.process_packet(
    create_packet(5),
    sender_address
)

key = (
    sender_address,
    SENDER_ID,
    SESSION_ID,
    STREAM_ID
)

buffer = receiver.packet_buffers.get(key, {})

assert 5 not in buffer

assert receiver.expected_sequences.get(key, 1) == 1

print("PASS: Packet 5 was not buffered.")


# =====================================
# TEST 2: PACKET INSIDE WINDOW
# =====================================

print("\nTEST 2: Out-of-order packet inside window")

receiver.process_packet(
    create_packet(4),
    sender_address
)

buffer = receiver.packet_buffers.get(key, {})

assert 4 in buffer

assert receiver.expected_sequences.get(key, 1) == 1

print("PASS: Packet 4 was buffered.")


# =====================================
# TEST 3: BITMAP GENERATION
# =====================================

print("\nTEST 3: ACK bitmap generation")

bitmap = receiver.create_ack_bitmap(
    1,
    buffer
)

# Expected = 1
# Packet 4 is received.
# Bit position = 4 - 1 - 1 = 2
# Bitmap = 00000100 = 4

assert bitmap == 4

print("Expected bitmap: 4")
print("Actual bitmap:", bitmap)

print("PASS: Bitmap correctly identifies packet 4.")


# =====================================
# TEST 4: BUFFER SIZE
# =====================================

print("\nTEST 4: Receiver buffer limit")

# Only packet 4 should be stored.
assert len(buffer) <= WINDOW_SIZE

print("Buffered packets:", list(buffer.keys()))

print("PASS: Buffer remains within window limit.")


# =====================================
# FINAL RESULT
# =====================================

print("\n================================")
print("ALL RECEIVER WINDOW TESTS PASSED")
print("================================")

sock.close()
