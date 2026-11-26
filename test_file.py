
from fragmentation import fragment_file
from reassembly import FileReassembler

# Fragment original file
transfer_id, chunks, original_hash = fragment_file(
    "original.txt"
)

# Create receiver
receiver = FileReassembler()

# Send chunks in reverse order to test reassembly
result = None

for chunk in reversed(chunks):

    result = receiver.add_chunk(chunk)

# Save reconstructed file
if result is not None:

    receiver.save_file(
        result,
        "received.txt"
    )

    print("File transfer test completed!")

else:

    print("File incomplete!")
