
from transport import ReliableSender


sender = ReliableSender.__new__(ReliableSender)


send_base = 1
next_seq = 5


tests = [
    ("Valid cumulative ACK", 2, 0, True),
    ("Valid selective ACK", 1, 4, True),
    ("Multiple selective ACKs", 1, 14, False),
    ("ACK for unsent packet", 1, 8, False),
    ("ACK beyond sent range", 6, 0, False),
    ("Negative ACK", -1, 0, False),
    ("Negative bitmap", 1, -1, False),
    ("Stale ACK", 0, 0, False),
    ("Invalid bitmap range", 1, 0xFFFFFFFF, False)
]


print("\n========== ACK VALIDATION TESTS ==========\n")

passed = 0

for name, ack_num, bitmap, expected in tests:

    result = sender.validate_ack(
        ack_num,
        bitmap,
        send_base,
        next_seq
    )

    if result == expected:

        print("[PASS]", name)
        passed += 1

    else:

        print("[FAIL]", name)


print("\nResults:", passed, "/", len(tests))

if passed == len(tests):

    print("ALL TESTS PASSED")

else:

    print("SOME TESTS FAILED")
