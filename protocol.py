"""Application-independent reliable message transfer over UDP."""
import time
from packet import Packet, PacketType
from transport import TransferError
from application import make_metadata, parse_metadata

class ReliableTransfer:
    def __init__(self, endpoint, session_id, payload_size):
        self.endpoint = endpoint
        self.session_id = session_id
        self.payload_size = payload_size

    def send_message(self, message_id, data: bytes, kind: str, filename=""):
        if not data:
            raise ValueError("Empty messages are not allowed")
        started = time.monotonic()
        chunks = [data[i:i+self.payload_size] for i in range(0, len(data), self.payload_size)]
        metadata = make_metadata(kind, filename)
        if len(metadata) > self.payload_size:
            raise ValueError("File name metadata exceeds configured payload size")
        start = Packet(PacketType.START, self.session_id, message_id, seq=0,
                       total_len=len(data), payload=metadata)
        self.endpoint.send_reliable(start, PacketType.START)
        for seq, chunk in enumerate(chunks):
            packet = Packet(PacketType.DATA, self.session_id, message_id,
                            seq=seq, total_len=len(data), payload=chunk)
            self.endpoint.send_reliable(packet, PacketType.DATA)
            print(f"  [TX] DATA {seq+1}/{len(chunks)} ({len(chunk)} bytes)")
        end = Packet(PacketType.END, self.session_id, message_id,
                     seq=len(chunks), total_len=len(data), payload=b"")
        self.endpoint.send_reliable(end, PacketType.END)
        elapsed = max(time.monotonic() - started, 1e-9)
        throughput = len(data) / 1024.0 / elapsed
        self.endpoint.log.info(
            "[METRICS][SEND] useful_bytes=%d elapsed_s=%.6f throughput_KBps=%.3f "
            "data_packets_sent_including_retries=%d retransmissions=%d",
            len(data), elapsed, throughput,
            self.endpoint.stats["data_packets_sent"],
            self.endpoint.stats["retransmissions"])

    def receive_message(self):
        meta, data, session_id, message_id = self.endpoint.receive_message()
        kind, filename = parse_metadata(meta)
        return {"kind": kind, "filename": filename, "data": data,
                "session_id": session_id, "message_id": message_id}
