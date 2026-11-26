
import socket
import time

from packet import (
    encode_packet,
    decode_packet,
    CHAT,
    ACK,
    FLAG_NEEDS_ACK,
    MAX_PACKET_SIZE
)


class ReliableSender:

    def __init__(
        self,
        sock,
        my_id,
        receiver_id,
        receiver_address,
        session_id,
        stream_id=1,
        timeout=2,
        max_retries=5,
        window_size=4
    ):
        if window_size < 1:
            raise ValueError("Window size must be positive")

        self.sock = sock
        self.my_id = my_id
        self.receiver_id = receiver_id
        self.receiver_address = receiver_address
        self.session_id = session_id
        self.stream_id = stream_id
        self.timeout = timeout
        self.max_retries = max_retries
        self.window_size = window_size

        self.sequence_number = 1
        self.send_base = 1

    def send_message(self, message):
        return self.send_messages([message])

    def validate_ack(self, ack_num, ack_bitmap, send_base, next_seq):

        if type(ack_num) is not int or type(ack_bitmap) is not int:
            return False

        if not 0 <= ack_num <= 0xFFFFFFFF:
            return False

        if not 0 <= ack_bitmap <= 0xFFFFFFFF:
            return False

        if ack_num < send_base or ack_num > next_seq:
            return False

        for bit in range(32):
            if ack_bitmap & (1 << bit):
                seq = ack_num + bit + 1

                if seq >= next_seq:
                    return False

        return True

    def process_ack(
        self,
        ack,
        pending,
        acknowledged,
        send_base,
        next_seq
    ):
        if not isinstance(ack, dict):
            return send_base

        if (
            ack.get("type") != ACK
            or ack.get("sender_id") != self.receiver_id
            or ack.get("session_id") != self.session_id
            or ack.get("stream_id") != self.stream_id
        ):
            return send_base

        ack_num = ack.get("ack_num")
        bitmap = ack.get("ack_bitmap")

        if not self.validate_ack(
            ack_num, bitmap, send_base, next_seq
        ):
            return send_base

        # Cumulative acknowledgements
        for seq in list(pending):
            if seq < ack_num:
                acknowledged.add(seq)
                del pending[seq]

        # Selective acknowledgements
        for bit in range(32):
            if bitmap & (1 << bit):
                seq = ack_num + bit + 1

                if seq in pending:
                    acknowledged.add(seq)
                    del pending[seq]

        # Move base only over continuously acknowledged packets
        while send_base in acknowledged:
            send_base += 1

        return send_base

    def send_messages(self, messages):

        if not messages:
            return True

        packets = {}

        first_seq = self.sequence_number
        last_seq = first_seq + len(messages) - 1

        for message in messages:

            if isinstance(message, bytes):
                payload = message
            elif isinstance(message, str):
                payload = message.encode("utf-8")
            else:
                raise TypeError("Messages must be strings or bytes")

            seq = self.sequence_number

            packet = encode_packet(
                msg_type=CHAT,
                flags=FLAG_NEEDS_ACK,
                sender_id=self.my_id,
                session_id=self.session_id,
                stream_id=self.stream_id,
                seq_num=seq,
                ack_num=0,
                ack_bitmap=0,
                payload=payload
            )

            packets[seq] = packet
            self.sequence_number += 1

        self.send_base = first_seq
        next_seq = first_seq

        pending = {}
        acknowledged = set()

        print("\n========== SENDER STARTED ==========")
        print("Window size:", self.window_size)
        print("First sequence:", first_seq)
        print("Last sequence:", last_seq)

        try:
            while self.send_base <= last_seq:

                # Fill the sending window
                while (
                    next_seq <= last_seq
                    and next_seq < self.send_base + self.window_size
                ):
                    packet = packets[next_seq]

                    self.sock.sendto(
                        packet,
                        self.receiver_address
                    )

                    pending[next_seq] = {
                        "packet": packet,
                        "last_sent": time.monotonic(),
                        "retries": 0
                    }

                    print("Sending sequence:", next_seq)
                    next_seq += 1

                # Calculate next timeout
                current_time = time.monotonic()

                if pending:
                    next_timeout = min(
                        item["last_sent"] + self.timeout
                        for item in pending.values()
                    )

                    wait_time = max(
                        0.001,
                        next_timeout - current_time
                    )
                else:
                    wait_time = self.timeout

                self.sock.settimeout(wait_time)

                # Receive ACK
                try:
                    ack_data, address = self.sock.recvfrom(
                        MAX_PACKET_SIZE
                    )
                except socket.timeout:
                    ack_data = None
                    address = None

                if ack_data is not None:

                    if address == self.receiver_address:

                        try:
                            ack = decode_packet(ack_data)
                        except (ValueError, TypeError):
                            ack = None

                        if ack is not None:

                            old_base = self.send_base

                            self.send_base = self.process_ack(
                                ack,
                                pending,
                                acknowledged,
                                self.send_base,
                                next_seq
                            )

                            if self.send_base > old_base:
                                print("WINDOW ADVANCED")
                                print("New send_base:", self.send_base)

                # Retransmit unacknowledged packets
                current_time = time.monotonic()

                for seq in list(pending):

                    item = pending[seq]

                    if (
                        current_time - item["last_sent"]
                        >= self.timeout
                    ):

                        if item["retries"] >= self.max_retries:
                            print("Maximum retries reached:", seq)
                            return False

                        item["retries"] += 1

                        print("\nTIMEOUT: Retransmitting:", seq)
                        print("Retry:", item["retries"])

                        self.sock.sendto(
                            item["packet"],
                            self.receiver_address
                        )

                        item["last_sent"] = time.monotonic()

            print("\n========== TRANSFER SUCCESS ==========")
            print("All messages acknowledged.")

            return True

        finally:
            self.sock.settimeout(None)


class ReliableReceiver:

    def __init__(self, sock, my_id, window_size=4):

        if window_size < 1:
            raise ValueError("Window size must be positive")

        self.sock = sock
        self.my_id = my_id
        self.window_size = window_size

        self.expected_sequences = {}
        self.packet_buffers = {}

        self.delivered_count = 0

        self.drop_first_ack = False
        self.drop_first_data_packet = False

    def deliver_message(self, msg):

        message = msg["payload"].decode(
            "utf-8",
            errors="replace"
        )

        self.delivered_count += 1

        print("\nNew message delivered!")
        print("Sender:", msg["sender_id"])
        print("Sequence:", msg["seq_num"])
        print("Message:", message)
        print("Total delivered:", self.delivered_count)

    def create_ack_bitmap(self, expected, buffer):

        bitmap = 0

        for seq in buffer:

            bit_position = seq - expected - 1

            if 0 <= bit_position < 32:
                bitmap |= (1 << bit_position)

        return bitmap

    def send_ack(self, msg, address, expected, buffer):

        bitmap = self.create_ack_bitmap(expected, buffer)

        ack_packet = encode_packet(
            msg_type=ACK,
            flags=0,
            sender_id=self.my_id,
            session_id=msg["session_id"],
            stream_id=msg["stream_id"],
            seq_num=0,
            ack_num=expected,
            ack_bitmap=bitmap,
            payload=b""
        )

        if self.drop_first_ack:
            self.drop_first_ack = False
            print("TEST: First ACK intentionally dropped.")
            return

        self.sock.sendto(ack_packet, address)

        print("\nACK sent")
        print("Next expected:", expected)
        print("Bitmap:", bin(bitmap))

    def process_packet(self, data, address):

        try:
            msg = decode_packet(data)
        except (ValueError, TypeError) as error:
            print("Invalid packet:", error)
            return

        if msg["type"] != CHAT:
            return

        if self.drop_first_data_packet:
            self.drop_first_data_packet = False
            print("TEST: First data packet intentionally dropped.")
            return

        sender_id = msg["sender_id"]
        session_id = msg["session_id"]
        stream_id = msg["stream_id"]
        seq = msg["seq_num"]

        if seq == 0:
            return

        key = (
            address,
            sender_id,
            session_id,
            stream_id
        )

        expected = self.expected_sequences.get(key, 1)
        buffer = self.packet_buffers.setdefault(key, {})

        # Expected packet
        if seq == expected:

            print("\nExpected packet received:", seq)
            self.deliver_message(msg)

            expected += 1

            # Deliver consecutive buffered packets
            while expected in buffer:

                buffered_msg = buffer.pop(expected)

                print("Releasing buffered packet:", expected)
                self.deliver_message(buffered_msg)

                expected += 1

            self.expected_sequences[key] = expected

        # Duplicate packet
        elif seq < expected:

            print("Duplicate packet ignored:", seq)

        # Out-of-order packet
        else:

            if seq < expected + self.window_size:

                if seq not in buffer:

                    buffer[seq] = msg

                    print("\nOut-of-order packet received.")
                    print("Expected:", expected)
                    print("Received:", seq)
                    print("Packet buffered:", seq)

                else:
                    print("Duplicate buffered packet:", seq)

            else:

                print("\nPacket outside receiver window.")
                print("Expected:", expected)
                print("Received:", seq)

        # Save receiver state and clean empty buffers
        self.expected_sequences[key] = expected

        if not buffer:
            self.packet_buffers.pop(key, None)

        # Send current ACK state
        if msg["flags"] & FLAG_NEEDS_ACK:

            self.send_ack(
                msg,
                address,
                expected,
                buffer
            )

    def receive_forever(self):

        print("\nReliable Receiver Started")
        print("Window size:", self.window_size)
        print("Listening for incoming packets...")

        try:
            while True:

                data, address = self.sock.recvfrom(
                    MAX_PACKET_SIZE
                )

                self.process_packet(data, address)

        except KeyboardInterrupt:
            print("\nReceiver stopped.")

        except OSError as error:
            print("Socket error:", error)

        finally:
            self.sock.close()

