"""RUDP wire format and packet serialization."""
import struct
from dataclasses import dataclass
from enum import IntEnum
from config import MAGIC, VERSION
from checksum import internet_checksum, checksum_valid

class PacketType(IntEnum):
    START = 1
    DATA = 2
    END = 3
    ACK = 4
    CLOSE = 5
    CLOSE_ACK = 6

# magic, version, type, flags, session, message, seq, ack, total_len,
# payload_len, checksum. All integers use network byte order.
_HEADER = struct.Struct("!4sBBBBQIIIIHH")
HEADER_SIZE = _HEADER.size
NO_ACK = 0xFFFFFFFF

@dataclass(frozen=True)
class Packet:
    packet_type: PacketType
    session_id: int
    message_id: int = 0
    seq: int = 0
    ack: int = NO_ACK
    total_len: int = 0
    payload: bytes = b""
    flags: int = 0

    def encode(self) -> bytes:
        if len(self.payload) > 65535:
            raise ValueError("Packet payload exceeds wire-format limit")
        head0 = _HEADER.pack(
            MAGIC, VERSION, int(self.packet_type), self.flags, 0,
            self.session_id, self.message_id, self.seq, self.ack,
            self.total_len, len(self.payload), 0
        )
        raw0 = head0 + self.payload
        csum = internet_checksum(raw0)
        head = _HEADER.pack(
            MAGIC, VERSION, int(self.packet_type), self.flags, 0,
            self.session_id, self.message_id, self.seq, self.ack,
            self.total_len, len(self.payload), csum
        )
        return head + self.payload

    @classmethod
    def decode(cls, raw: bytes):
        if len(raw) < HEADER_SIZE:
            raise ValueError("Truncated RUDP header")
        fields = _HEADER.unpack(raw[:HEADER_SIZE])
        magic, version, ptype, flags, reserved, session, msg, seq, ack, total, plen, csum = fields
        if magic != MAGIC or version != VERSION:
            raise ValueError("Unknown RUDP packet signature/version")
        if len(raw) != HEADER_SIZE + plen:
            raise ValueError("Payload length mismatch")
        if not checksum_valid(raw):
            raise ValueError("Checksum mismatch")
        try:
            kind = PacketType(ptype)
        except ValueError:
            raise ValueError("Unknown packet type")
        return cls(kind, session, msg, seq, ack, total, raw[HEADER_SIZE:], flags)

def peek_header(raw: bytes):
    """Best-effort header parse for emulator classification; does not validate checksum."""
    if len(raw) < HEADER_SIZE:
        return None
    f = _HEADER.unpack(raw[:HEADER_SIZE])
    if f[0] != MAGIC:
        return None
    try:
        return Packet(PacketType(f[2]), f[5], f[6], f[7], f[8], f[9], raw[HEADER_SIZE:],
                      f[3])
    except ValueError:
        return None

def corrupt_packet(raw: bytes) -> bytes:
    """Flip one payload/header bit after checksum creation."""
    if not raw:
        return raw
    b = bytearray(raw)
    index = HEADER_SIZE if len(b) > HEADER_SIZE else len(b) - 1
    b[index] ^= 0x01
    return bytes(b)
