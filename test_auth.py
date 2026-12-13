import time, unittest
from udp_transport import UdpTransport
A,B,C="00000000000000a1","00000000000000b2","00000000000000c3"
def mk(pid,key):
    t=UdpTransport(pid,"127.0.0.1",0,key=key); t.start(); return t
class T(unittest.TestCase):
    def test_same_key_works_wrong_key_dropped(self):
        a,b,c=mk(A,"secret"),mk(B,"secret"),mk(C,"WRONG")
        got=[]
        b.on_message(lambda s,t,p,r: (got.append((s,p)), (9,b"ok"))[1])
        for t in (a,b,c):
            for o in (a,b,c):
                if o is not t: t.add_peer(o.my_id,("127.0.0.1",o.port))
        self.assertEqual(a.request(B,6,b"hello",timeout=2.0),(9,b"ok"))   # honest peer works
        self.assertIsNone(c.request(B,6,b"evil",timeout=1.0))              # attacker ignored
        self.assertEqual([p for _,p in got],[b"hello"])
        self.assertGreaterEqual(b.rejected,1)
        big=bytes(range(256))*300                                          # fragmented message still works
        b.on_message(lambda s,t,p,r:(9,p))
        self.assertEqual(a.request(B,6,big,timeout=5.0),(9,big))
        for t in (a,b,c): t.close()
unittest.main()