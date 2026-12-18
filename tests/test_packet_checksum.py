import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from checksum import internet_checksum, checksum_valid
from packet import Packet, PacketType

class PacketChecksumTests(unittest.TestCase):
    def test_checksum_round_trip(self):
        for payload in (b"a", b"ab", b"odd-length", bytes(range(255))):
            raw = b"header" + payload
            csum = internet_checksum(raw)
            padded = raw if len(raw) % 2 == 0 else raw + b"\x00"
            self.assertTrue(checksum_valid(padded + csum.to_bytes(2, "big")))

    def test_packet_encode_decode(self):
        p = Packet(PacketType.DATA, 123, 7, seq=2, total_len=5, payload=b"hello")
        self.assertEqual(Packet.decode(p.encode()), p)

    def test_corruption_detected(self):
        p = Packet(PacketType.DATA, 123, 7, seq=2, total_len=5, payload=b"hello")
        raw = bytearray(p.encode())
        raw[-1] ^= 1
        with self.assertRaises(ValueError):
            Packet.decode(bytes(raw))

if __name__ == "__main__":
    unittest.main()
