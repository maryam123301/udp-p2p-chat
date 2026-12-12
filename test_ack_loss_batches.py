
import socket
import threading
import time

from transport import ReliableSender, ReliableReceiver


# ==========================================
# CONFIGURATION
# ==========================================

SENDER_ID = 101
RECEIVER_ID = 202

SESSION_ID = 987654
STREAM_ID = 1

WINDOW_SIZE = 4

TIMEOUT = 0.4
MAX_RETRIES = 8


# ==========================================
# TRACKING RECEIVER
# ==========================================

class TrackingReceiver(ReliableReceiver):

    def __init__(self, sock, my_id, window_size):

        super().__init__(
            sock,
            my_id,
            window_size
        )

        self.delivered_sequences = []

    def deliver_message(self, msg):

        self.delivered_sequences.append(
            msg["seq_num"]
        )

        super().deliver_message(msg)


# ==========================================
# UDP SOCKETS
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

receiver = TrackingReceiver(
    receiver_sock,
    RECEIVER_ID,
    WINDOW_SIZE
)

# Drop only the first ACK
receiver.drop_first_ack = True


# ==========================================
# RECEIVER THREAD
# ==========================================

stop_event = threading.Event()


def receiver_loop():

    print("\nReceiver listening...")

    while not stop_event.is_set():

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
# RUN TESTS
# ==========================================

try:

    receiver_thread.start()

    time.sleep(0.2)

    # ======================================
    # TEST A: ACK LOSS
    # ======================================

    print("\n================================")
    print("TEST A: ACK LOSS RECOVERY")
    print("================================")

    batch_one = [
        "First batch - 1",
        "First batch - 2",
        "First batch - 3",
        "First batch - 4"
    ]

    result_one = sender.send_messages(batch_one)

    assert result_one is True, (
        "First batch failed."
    )

    assert receiver.delivered_sequences == [
        1, 2, 3, 4
    ], "Incorrect first batch delivery."

    assert receiver.delivered_count == 4

    print("\nPASS: ACK loss recovered.")

    print("PASS: No duplicate delivery.")

    # ======================================
    # TEST B: SEQUENCE CONTINUITY
    # ======================================

    print("\n================================")
    print("TEST B: BATCH CONTINUITY")
    print("================================")

    batch_two = [
        "Second batch - 1",
        "Second batch - 2",
        "Second batch - 3",
        "Second batch - 4"
    ]

    result_two = sender.send_messages(batch_two)

    assert result_two is True, (
        "Second batch failed."
    )

    expected_sequences = [
        1, 2, 3, 4, 5, 6, 7, 8
    ]

    assert receiver.delivered_sequences == expected_sequences, (
        "Sequence continuity failed."
    )

    assert receiver.delivered_count == 8

    # ======================================
    # TEST C: FINAL ACK STATE
    # ======================================

    key = (
        sender_sock.getsockname(),
        SENDER_ID,
        SESSION_ID,
        STREAM_ID
    )

    expected = receiver.expected_sequences.get(key)

    assert expected == 9, (
        "Final expected sequence should be 9."
    )

    assert sender.sequence_number == 9, (
        "Sender sequence number should be 9."
    )

    assert sender.send_base == 9, (
        "Sender window base should be 9."
    )

    # ======================================
    # FINAL RESULT
    # ======================================

    print("\n================================")
    print("ALL ACK LOSS AND BATCH TESTS PASSED")
    print("================================")

    print("ACK loss recovery: PASS")
    print("Duplicate suppression: PASS")
    print("Batch 1 sequences: 1-4")
    print("Batch 2 sequences: 5-8")
    print("Final expected sequence: 9")
    print("Final sender base: 9")

except AssertionError as error:

    print("\nTEST FAILED:", error)

except Exception as error:

    print("\nUNEXPECTED ERROR:", error)

finally:

    stop_event.set()

    receiver_sock.close()
    sender_sock.close()

    receiver_thread.join(timeout=1)
