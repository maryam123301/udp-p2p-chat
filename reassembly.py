
import hashlib
import os

from fragmentation import parse_chunk


class FileReassembler:

    def __init__(self):

        self.transfers = {}

    def add_chunk(self, payload):

        chunk = parse_chunk(payload)

        transfer_id = chunk["transfer_id"]
        index = chunk["index"]
        total = chunk["total_chunks"]
        file_hash = chunk["file_hash"]
        data = chunk["data"]

        if transfer_id not in self.transfers:

            self.transfers[transfer_id] = {
                "total": total,
                "file_hash": file_hash,
                "chunks": {}
            }

        transfer = self.transfers[transfer_id]

        if (
            transfer["total"] != total
            or transfer["file_hash"] != file_hash
        ):

            raise ValueError("Inconsistent transfer metadata")

        if index in transfer["chunks"]:

            print("Duplicate chunk ignored:", index)

            return None

        transfer["chunks"][index] = data

        print(
            "Chunk received:",
            index + 1,
            "/",
            total
        )

        if len(transfer["chunks"]) != total:

            return None

        file_data = b"".join(
            transfer["chunks"][i]
            for i in range(total)
        )

        received_hash = hashlib.sha256(file_data).digest()

        if received_hash != file_hash:

            del self.transfers[transfer_id]

            raise ValueError("SHA-256 verification failed")

        print("\nFile reassembly completed")
        print("SHA-256 verification successful")

        del self.transfers[transfer_id]

        return file_data

    def save_file(self, file_data, output_path):

        directory = os.path.dirname(output_path)

        if directory:
            os.makedirs(directory, exist_ok=True)

        with open(output_path, "wb") as file:
            file.write(file_data)

        print("File saved:", output_path)
