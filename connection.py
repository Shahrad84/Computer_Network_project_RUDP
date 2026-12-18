"""Logical session establishment and teardown over UDP."""
import secrets
from packet import Packet, PacketType
from transport import TransferError

class Connection:
    def __init__(self, endpoint, session_id=None):
        self.endpoint = endpoint
        self.session_id = session_id if session_id is not None else secrets.randbits(64)
        self.next_message_id = 1
        self.opened = False

    def open(self):
        # START uses reliable stop-and-wait. The session identifier makes retries idempotent.
        p = Packet(PacketType.START, self.session_id, 0, seq=0, total_len=0,
                   payload=b"SESSION")
        self.endpoint.send_reliable(p, PacketType.START)
        self.opened = True

    def new_message_id(self):
        mid = self.next_message_id
        self.next_message_id += 1
        return mid

    def close(self):
        if not self.opened:
            return
        p = Packet(PacketType.CLOSE, self.session_id, 0, seq=0, payload=b"BYE")
        self.endpoint.send_reliable(p, PacketType.CLOSE)
        self.opened = False
