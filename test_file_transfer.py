
import os
import socket
import threading
import tempfile
import time
import hashlib

from transport import ReliableSender
from file_sender import WINDOW_SIZE
from file_receiver import FileReceiver
from fragmentation import fragment_file


def main():

    with tempfile.TemporaryDirectory() as folder:

        original_path = os.path.join(folder, "original.bin")
        received_path = os.path.join(folder, "received.bin")

        # Create a test file.
        original_data = os.urandom(15000)

        with open(original_path, "wb") as file:
            file.write(original_data)

        receiver_socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM
        )

        receiver_socket.bind(("127.0.0.1", 0))

        receiver_address = receiver_socket.getsockname()

        receiver = FileReceiver(
            sock=receiver_socket,
            my_id=202,
            output_path=received_path
        )

        receiver.drop_first_data_packet = False
        receiver.drop_first_ack = False

        receiver_thread = threading.Thread(
            target=receiver.receive_forever,
            daemon=True
        )

        receiver_thread.start()

        sender_socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM
        )

        sender_socket.bind(("127.0.0.1", 0))

        transfer_id, chunks, original_hash = fragment_file(
            original_path
        )

        messages = [chunk.hex() for chunk in chunks]

        sender = ReliableSender(
            sock=sender_socket,
            my_id=101,
            receiver_id=202,
            receiver_address=receiver_address,
            session_id=123456,
            stream_id=1,
            timeout=1,
            max_retries=5,
            window_size=WINDOW_SIZE
        )

        print("\nStarting end-to-end file transfer test")

        try:

            success = sender.send_messages(messages)

            if not success:
                raise RuntimeError("Reliable sender reported failure")

            # Wait until receiver completes reassembly.
            deadline = time.monotonic() + 5

            while (
                not os.path.exists(received_path)
                and time.monotonic() < deadline
            ):
                time.sleep(0.05)

            if not os.path.exists(received_path):
                raise RuntimeError("Receiver did not create output file")

            with open(received_path, "rb") as file:
                received_data = file.read()

            original_digest = hashlib.sha256(original_data).hexdigest()
            received_digest = hashlib.sha256(received_data).hexdigest()

            print("\n========== FINAL VERIFICATION ==========")

            print("Original size:", len(original_data))
            print("Received size:", len(received_data))

            print("Original SHA-256:", original_digest)
            print("Received SHA-256:", received_digest)

            if original_data == received_data and original_digest == received_digest:

                print("\nTEST PASSED")
                print("Original and received files are identical.")

            else:

                print("\nTEST FAILED")
                print("Files do not match.")

        finally:

            sender_socket.close()
            receiver_socket.close()


if __name__ == "__main__":

    main()
