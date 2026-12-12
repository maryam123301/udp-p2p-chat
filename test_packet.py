
from packet import *

# Original message
message = b"Hello from Peer A!"

# Encode packet
packet = encode_packet(
    msg_type=CHAT,
    sender_id=101,
    session_id=1,
    stream_id=1,
    seq_num=1,
    ack_num=0,
    ack_bitmap=0,
    payload=message
)

print("Encoded packet size:", len(packet))

# Decode packet
decoded = decode_packet(packet)

print("\nDecoded packet information:")
print("Type:", decoded["type"])
print("Sender ID:", decoded["sender_id"])
print("Sequence Number:", decoded["seq_num"])
print("Payload:", decoded["payload"].decode())

# Verify correctness
assert decoded["sender_id"] == 101
assert decoded["seq_num"] == 1
assert decoded["payload"] == message

print("\nPacket test successful!")
