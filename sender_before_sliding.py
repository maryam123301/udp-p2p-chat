
import socket
import secrets

from transport import ReliableSender


MY_ID = 101
RECEIVER_ID = 202

SESSION_ID = secrets.randbits(32)

RECEIVER_ADDRESS = ("127.0.0.1", 5001)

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
    session_id=SESSION_ID,
    stream_id=1,
    timeout=2,
    max_retries=5
)

print("Reliable Sender Started")

try:

    while True:

        message = input("\nEnter message (or exit): ")

        if message.lower() == "exit":
            break

        success = sender.send_message(message)

        if success:
            print("Message delivered successfully.")

        else:
            print("Message delivery failed.")

except KeyboardInterrupt:

    print("\nSender stopped.")

finally:

    sock.close()
x
