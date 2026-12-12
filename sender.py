kk
import socket
import secrets
import os

from transport import ReliableSender
from fragmentation import fragment_file


MY_ID = 101
RECEIVER_ID = 202

RECEIVER_ADDRESS = ("127.0.0.1", 5001)

WINDOW_SIZE = 4


def main():

    file_path = input("Enter file path to send: ").strip()

    if not os.path.isfile(file_path):

        print("File does not exist.")

        return

    # Fragment file into binary chunks.
    transfer_id, chunks, original_hash = fragment_file(file_path)

    # Convert chunks to hex strings.
    # 500 bytes of chunk data + 56 bytes metadata = 556 bytes.
    # Hex representation = 1112 bytes, within 1160-byte payload.
    messages = []

    for chunk in chunks:

        messages.append(chunk.hex())

    session_id = secrets.randbits(32)

    sock = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    sock.bind(("0.0.0.0", 0))

    sender = ReliableSender(
        sock=sock,
        my_id=MY_ID,
        receiver_id=RECEIVER_ID,
        receiver_address=RECEIVER_ADDRESS,
        session_id=session_id,
        stream_id=1,
        timeout=2,
        max_retries=5,
        window_size=WINDOW_SIZE
    )

    print("\nReliable UDP File Sender")
    print("File:", file_path)
    print("Transfer ID:", transfer_id.hex())
    print("Total chunks:", len(messages))
    print("Window size:", WINDOW_SIZE)

    try:

        success = sender.send_messages(messages)

        if success:

            print("\nAll file chunks acknowledged.")
            print("Sender transfer completed.")

        else:

            print("\nFile transfer failed.")

    finally:

        sock.close()


if __name__ == "__main__":

    main()

