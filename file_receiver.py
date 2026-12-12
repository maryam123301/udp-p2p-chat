
import socket

from transport import ReliableReceiver
from reassembly import FileReassembler


MY_ID = 202
PORT = 5001

WINDOW_SIZE = 4

OUTPUT_FILE = "received_file.bin"


class FileReceiver(ReliableReceiver):

    def __init__(self, sock, my_id, output_path):

        super().__init__(
            sock=sock,
            my_id=my_id,
            window_size=WINDOW_SIZE
        )

        self.reassembler = FileReassembler()
        self.output_path = output_path

        self.completed_files = 0

    def deliver_message(self, msg):

        try:

            # Sender sends each binary chunk as hexadecimal text.
            encoded_chunk = msg["payload"].decode("ascii")

            chunk_payload = bytes.fromhex(encoded_chunk)

            print("\nFile chunk delivered by reliable transport")

            result = self.reassembler.add_chunk(chunk_payload)

            if result is not None:

                self.reassembler.save_file(
                    result,
                    self.output_path
                )

                self.completed_files += 1

                print("\nFILE TRANSFER COMPLETED")
                print("Total completed files:", self.completed_files)

        except (UnicodeDecodeError, ValueError) as error:

            print("Invalid file chunk:", error)


def main():

    sock = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    sock.bind(("0.0.0.0", PORT))

    receiver = FileReceiver(
        sock=sock,
        my_id=MY_ID,
        output_path=OUTPUT_FILE
    )

    receiver.drop_first_data_packet = False
    receiver.drop_first_ack = False

    print("\nReliable UDP File Receiver")
    print("Listening on port:", PORT)
    print("Window size:", WINDOW_SIZE)
    print("Output file:", OUTPUT_FILE)

    receiver.receive_forever()


if __name__ == "__main__":

    main()
