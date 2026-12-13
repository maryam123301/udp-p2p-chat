
import socket
import threading
import time

from transport import ReliableSender, ReliableReceiver
from packet import decode_packet, CHAT


# ==========================================
# TEST CONFIGURATION
# ==========================================

SENDER_ID = 101
RECEIVER_ID = 202

SESSION_ID = 987654
STREAM_ID = 1

WINDOW_SIZE = 4

TIMEOUT = 0.4
MAX_RETRIES = 8

MESSAGES = [
    "Packet 1",
    "Packet 2",
    "Packet 3",
    "Packet 4"
]

# These packets will be dropped once.
PACKETS_TO_DROP = {2, 3}


# ==========================================
# LOSSY RECEIVER
# ==========================================

class LossyReceiver(ReliableReceiver):

    def __init__(self, sock, my_id, window_size):

        super().__init__(
            sock=sock,
            my_id=my_id,
            window_size=window_size
        )

        self.packets_to_drop = set(PACKETS_TO_DROP)

        self.delivered_sequences = []

        self.received_sequences = []

    # --------------------------------------
    # Simulate packet loss
    # --------------------------------------

    def process_packet(self, data, address):

        try:

            msg = decode_packet(data)

        except (ValueError, TypeError):

            print("Invalid packet received.")

            return

        if msg["type"] == CHAT:

            seq = msg["seq_num"]

            self.received_sequences.append(seq)

            if seq in self.packets_to_drop:

                self.packets_to_drop.remove(seq)

                print("\n================================")
                print("SIMULATED PACKET LOSS")
                print("Dropped sequence:", seq)
                print("================================")

                # Do not pass dropped packet
                # to the actual receiver.

                return

        # Normal receiver processing
        super().process_packet(data, address)

    # --------------------------------------
    # Record delivered sequence numbers
    # --------------------------------------

    def deliver_message(self, msg):

        self.delivered_sequences.append(
            msg["seq_num"]
        )

        super().deliver_message(msg)


# ==========================================
# CREATE UDP SOCKETS
# ==========================================

receiver_sock = socket.socket(
    socket.AF_INET,
    socket.SOCK_DGRAM
)

receiver_sock.bind(
    ("127.0.0.1", 0)
)

receiver_sock.settimeout(0.1)

receiver_address = receiver_sock.getsockname()


sender_sock = socket.socket(
    socket.AF_INET,
    socket.SOCK_DGRAM
)

sender_sock.bind(
    ("127.0.0.1", 0)
)


# ==========================================
# CREATE RECEIVER
# ==========================================

receiver = LossyReceiver(
    sock=receiver_sock,
    my_id=RECEIVER_ID,
    window_size=WINDOW_SIZE
)


# ==========================================
# RECEIVER THREAD
# ==========================================

stop_receiver = threading.Event()


def receiver_loop():

    print("\nReceiver listening...")
    
    while not stop_receiver.is_set():

        try:

            data, address = receiver_sock.recvfrom(1200)

        except socket.timeout:

            continue

        except OSError:

            break

        receiver.process_packet(data, address)


receiver_thread = threading.Thread(
    target=receiver_loop,
    daemon=True
)


# ==========================================
# CREATE SENDER
# ==========================================

sender = ReliableSender(
    sock=sender_sock,
    my_id=SENDER_ID,
    receiver_id=RECEIVER_ID,
    receiver_address=receiver_address,
    session_id=SESSION_ID,
    stream_id=STREAM_ID,
    timeout=TIMEOUT,
    max_retries=MAX_RETRIES,
    window_size=WINDOW_SIZE
)


# ==========================================
# RUN TEST
# ==========================================

success = False

try:

    receiver_thread.start()

    time.sleep(0.2)

    print("\n================================")
    print("MULTIPLE PACKET LOSS TEST")
    print("================================")

    print("Window size:", WINDOW_SIZE)

    print("Packets to drop:", sorted(PACKETS_TO_DROP))

    print("\nSending four messages...")

    success = sender.send_messages(MESSAGES)

    # ======================================
    # VERIFY RESULTS
    # ======================================

    print("\n================================")
    print("VERIFYING RESULTS")
    print("================================")

    print(
        "Received sequences:",
        receiver.received_sequences
    )

    print(
        "Delivered sequences:",
        receiver.delivered_sequences
    )

    print(
        "Remaining simulated drops:",
        receiver.packets_to_drop
    )

    # Test 1: Sender must succeed
    assert success is True, "Sender failed."

    # Test 2: Both losses must have occurred
    assert len(receiver.packets_to_drop) == 0, (
        "Expected packet losses did not occur."
    )

    # Test 3: Exactly four messages delivered
    assert receiver.delivered_count == 4, (
        "Incorrect delivery count."
    )

    # Test 4: Correct delivery order
    assert receiver.delivered_sequences == [
        1, 2, 3, 4
    ], "Messages were not delivered in order."

    # Test 5: No duplicate delivery
    assert len(set(receiver.delivered_sequences)) == 4, (
        "Duplicate message delivery detected."
    )

    # Test 6: Receiver advanced correctly
    key = (
        sender_sock.getsockname(),
        SENDER_ID,
        SESSION_ID,
        STREAM_ID
    )

    expected = receiver.expected_sequences.get(key)

    assert expected == 5, (
        "Receiver expected sequence should be 5."
    )

    # ======================================
    # FINAL RESULT
    # ======================================

    print("\n================================")
    print("ALL MULTIPLE LOSS TESTS PASSED")
    print("================================")

    print("Packet 2 recovered.")
    print("Packet 3 recovered.")
    print("Delivery order preserved.")
    print("No duplicate delivery.")
    print("Cumulative ACK advanced to 5.")

except AssertionError as error:

    print("\nTEST FAILED:", error)

except Exception as error:

    print("\nUNEXPECTED ERROR:", error)

finally:

    stop_receiver.set()

    receiver_sock.close()

    sender_sock.close()

    receiver_thread.join(timeout=1)
