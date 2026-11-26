
import socket

from transport import ReliableReceiver


# =====================================
# CONFIGURATION
# =====================================

MY_ID = 202
PORT = 5001

WINDOW_SIZE = 4


# =====================================
# UDP SOCKET
# =====================================

sock = socket.socket(
    socket.AF_INET,
    socket.SOCK_DGRAM
)

sock.bind(("0.0.0.0", PORT))


# =====================================
# RELIABLE RECEIVER
# =====================================

receiver = ReliableReceiver(
    sock=sock,
    my_id=MY_ID,
    window_size=WINDOW_SIZE
)


# =====================================
# LOSS SIMULATION
# =====================================

# True = intentionally drop first data packet
# False = normal operation

receiver.drop_first_data_packet = True

# Drop first ACK if this is True
receiver.drop_first_ack = False


# =====================================
# START RECEIVER
# =====================================

print("Reliable UDP Receiver")
print("Listening on port:", PORT)
print("Window size:", WINDOW_SIZE)

receiver.receive_forever()
