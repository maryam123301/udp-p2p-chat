
import struct

# =====================================
# PROTOCOL CONFIGURATION
# =====================================

MAGIC = b"P2"
VERSION = 1

MAX_PACKET_SIZE = 1200

# Original 40-byte header - unchanged
HEADER_FORMAT = "!2sBBHHQIIIIIHH"

HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER_SIZE


# =====================================
# MESSAGE TYPES
# =====================================

JOIN = 1
LEAVE = 2
HEARTBEAT = 3
CHAT = 4
ACK = 5
CHUNK_REQUEST = 6
CHUNK_DATA = 7

# Additional message types
WELCOME = 8
CHUNK_STORE = 9
CHUNK_NOT_FOUND = 10


# =====================================
# FLAGS
# =====================================

FLAG_NEEDS_ACK = 1


# =====================================
# PACKET ENCODING
# =====================================

def encode_packet(
    msg_type,
    sender_id,
    session_id,
    stream_id,
    seq_num,
    ack_num,
    ack_bitmap,
    payload=b"",
    flags=0
):

    if not isinstance(payload, bytes):
        raise TypeError("Payload must be bytes")

    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError("Payload is too large")

    if not 0 <= sender_id <= 0xFFFFFFFFFFFFFFFF:
        raise ValueError("Invalid sender ID")

    if not 0 <= session_id <= 0xFFFFFFFF:
        raise ValueError("Invalid session ID")

    if not 0 <= stream_id <= 0xFFFFFFFF:
        raise ValueError("Invalid stream ID")

    if not 0 <= seq_num <= 0xFFFFFFFF:
        raise ValueError("Invalid sequence number")

    if not 0 <= ack_num <= 0xFFFFFFFF:
        raise ValueError("Invalid ACK number")

    if not 0 <= ack_bitmap <= 0xFFFFFFFF:
        raise ValueError("Invalid ACK bitmap")

    if not 0 <= msg_type <= 255:
        raise ValueError("Invalid message type")

    if not 0 <= flags <= 65535:
        raise ValueError("Invalid flags")

    header = struct.pack(
        HEADER_FORMAT,
        MAGIC,
        VERSION,
        msg_type,
        flags,
        HEADER_SIZE,
        sender_id,
        session_id,
        stream_id,
        seq_num,
        ack_num,
        ack_bitmap,
        len(payload),
        0
    )

    return header + payload


# =====================================
# PACKET DECODING
# =====================================

def decode_packet(packet):

    if len(packet) < HEADER_SIZE:
        raise ValueError("Packet is too short")

    if len(packet) > MAX_PACKET_SIZE:
        raise ValueError("Packet is too large")

    fields = struct.unpack(
        HEADER_FORMAT,
        packet[:HEADER_SIZE]
    )

    (
        magic,
        version,
        msg_type,
        flags,
        header_length,
        sender_id,
        session_id,
        stream_id,
        seq_num,
        ack_num,
        ack_bitmap,
        payload_length,
        reserved
    ) = fields

    if magic != MAGIC:
        raise ValueError("Invalid protocol magic")

    if version != VERSION:
        raise ValueError("Unsupported version")

    if header_length != HEADER_SIZE:
        raise ValueError("Invalid header length")

    if reserved != 0:
        raise ValueError("Reserved field must be zero")

    if payload_length > MAX_PAYLOAD_SIZE:
        raise ValueError("Invalid payload length")

    if len(packet) != HEADER_SIZE + payload_length:
        raise ValueError("Payload length mismatch")

    payload = packet[HEADER_SIZE:]

    return {
        "magic": magic,
        "version": version,
        "type": msg_type,
        "flags": flags,
        "sender_id": sender_id,
        "session_id": session_id,
        "stream_id": stream_id,
        "seq_num": seq_num,
        "ack_num": ack_num,
        "ack_bitmap": ack_bitmap,
        "payload": payload
    }


if __name__ == "__main__":

    print("Header size:", HEADER_SIZE)
    print("Maximum payload:", MAX_PAYLOAD_SIZE)
