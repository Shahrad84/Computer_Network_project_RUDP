"""Stop-and-Wait RDT transport endpoint (RDT 2.2/3.0 principles)."""
import queue
import socket
import threading
import time
import logging
from packet import Packet, PacketType, NO_ACK, peek_header
from emulator import NetworkEmulator

class TransferError(Exception):
    pass

class RUDPEndpoint:
    def __init__(self, sock, peer, args, logger, role):
        self.sock = sock
        self.peer = peer
        self.args = args
        self.log = logger
        self.role = role
        self.emulator = NetworkEmulator(sock, logger, args, role)
        self.inbox = queue.Queue()
        self.ack_condition = threading.Condition()
        self.acks = {}
        self.last_good_ack = {}
        self.stats = {"data_packets_sent": 0, "retransmissions": 0,
                      "duplicate_packets_received": 0, "useful_bytes_delivered": 0}
        self.closed = threading.Event()
        self.rx_thread = threading.Thread(target=self._receive_loop, daemon=True,
                                          name=f"{role}-receiver")
        self.rx_thread.start()

    def _emit(self, packet):
        raw = packet.encode()
        self.emulator.send(raw, self.peer)

    def _receive_loop(self):
        self.sock.settimeout(0.2)
        while not self.closed.is_set():
            try:
                raw, addr = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            if addr[0] != self.peer[0] or addr[1] != self.peer[1]:
                self.log.warning("[PROTOCOL] Ignoring datagram from unexpected peer %s", addr)
                continue
            try:
                pkt = Packet.decode(raw)
            except ValueError as exc:
                self.log.warning("[PROTOCOL][CORRUPT_OR_INVALID] %s", exc)
                # If the header is still parseable, repeat the last good ACK (RDT 2.2).
                damaged = peek_header(raw)
                if damaged and damaged.packet_type in (PacketType.START, PacketType.DATA, PacketType.END):
                    key = (damaged.session_id, damaged.message_id)
                    last = self.last_good_ack.get(key, NO_ACK)
                    self.send_ack(damaged, last, damaged.packet_type)
                    self.log.info("[PROTOCOL][REPEAT_LAST_ACK] msg=%d ack=%d",
                                  damaged.message_id, last)
                continue
            if pkt.packet_type in (PacketType.ACK, PacketType.CLOSE_ACK):
                with self.ack_condition:
                    key = (pkt.session_id, pkt.message_id, pkt.ack, pkt.flags)
                    self.acks[key] = time.monotonic()
                    self.ack_condition.notify_all()
                self.log.info("[PROTOCOL][ACK_RECEIVED] ack=%d msg=%d flags=%d",
                              pkt.ack, pkt.message_id, pkt.flags)
            else:
                self.inbox.put(pkt)

    def _wait_ack(self, session_id, message_id, ack_no, acked_type):
        key = (session_id, message_id, ack_no, int(acked_type))
        deadline = time.monotonic() + self.args.timeout / 1000.0
        with self.ack_condition:
            while not self.closed.is_set():
                if key in self.acks:
                    del self.acks[key]
                    return True
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self.ack_condition.wait(remaining)
        return False

    def send_reliable(self, packet, acked_type=None):
        if acked_type is None:
            acked_type = packet.packet_type
        for attempt in range(self.args.max_retries + 1):
            if packet.packet_type == PacketType.DATA:
                self.stats["data_packets_sent"] += 1
                if attempt > 0:
                    self.stats["retransmissions"] += 1
            self.log.info("[PROTOCOL][SEND] type=%s msg=%d seq=%d attempt=%d",
                          packet.packet_type.name, packet.message_id, packet.seq, attempt + 1)
            self._emit(packet)
            if self._wait_ack(packet.session_id, packet.message_id, packet.seq, acked_type):
                self.log.info("[PROTOCOL][ACKED] type=%s msg=%d seq=%d",
                              packet.packet_type.name, packet.message_id, packet.seq)
                return
            if attempt < self.args.max_retries:
                self.log.warning("[PROTOCOL][TIMEOUT] msg=%d seq=%d; retransmitting",
                                 packet.message_id, packet.seq)
        self.log.error("[PROTOCOL][FAILURE] retry limit reached msg=%d seq=%d",
                       packet.message_id, packet.seq)
        raise TransferError(f"Retry limit reached for {packet.packet_type.name} seq={packet.seq}")

    def send_ack(self, received, ack_no, acked_type):
        ack = Packet(PacketType.ACK, received.session_id, received.message_id,
                     seq=0, ack=ack_no, flags=int(acked_type))
        self._emit(ack)

    def receive_message(self):
        """Receive one complete application message and ACK every accepted control/data packet."""
        active = {}
        delivered = set()
        last_good = {}
        while not self.closed.is_set():
            try:
                pkt = self.inbox.get(timeout=0.2)
            except queue.Empty:
                continue
            key = (pkt.session_id, pkt.message_id)
            if pkt.packet_type == PacketType.START:
                if key in active or key in delivered:
                    ack_no = last_good.get(key, 0)
                    self.send_ack(pkt, ack_no, PacketType.START)
                    self.log.info("[PROTOCOL][DUPLICATE] START msg=%d", pkt.message_id)
                    continue
                active[key] = {"meta": pkt.payload, "total": pkt.total_len,
                               "parts": {}, "last": -1}
                last_good[key] = pkt.seq
                self.last_good_ack[key] = pkt.seq
                self.send_ack(pkt, pkt.seq, PacketType.START)
                self.log.info("[PROTOCOL][START_ACCEPTED] msg=%d total=%d",
                              pkt.message_id, pkt.total_len)
            elif pkt.packet_type == PacketType.DATA:
                if key not in active:
                    # No valid START: acknowledge no progress, never deliver data.
                    self.send_ack(pkt, NO_ACK, PacketType.DATA)
                    continue
                state = active[key]
                expected = state["last"] + 1
                if pkt.seq == expected:
                    state["parts"][pkt.seq] = pkt.payload
                    state["last"] = pkt.seq
                    last_good[key] = pkt.seq
                    self.last_good_ack[key] = pkt.seq
                    self.send_ack(pkt, pkt.seq, PacketType.DATA)
                    self.log.info("[PROTOCOL][DATA_ACCEPTED] msg=%d seq=%d bytes=%d",
                                  pkt.message_id, pkt.seq, len(pkt.payload))
                else:
                    # RDT 2.2: repeat ACK for last correctly accepted packet.
                    self.send_ack(pkt, state["last"], PacketType.DATA)
                    self.stats["duplicate_packets_received"] += 1
                    self.log.warning("[PROTOCOL][DUPLICATE_OR_OUT_OF_ORDER] msg=%d got=%d expected=%d",
                                     pkt.message_id, pkt.seq, expected)
            elif pkt.packet_type == PacketType.CLOSE:
                # Reliable logical teardown: duplicate CLOSE is harmless and gets ACKed again.
                self.send_ack(pkt, pkt.seq, PacketType.CLOSE)
                self.log.info("[PROTOCOL][SESSION_CLOSE] session=%d", pkt.session_id)
                return None
            elif pkt.packet_type == PacketType.END:
                if key not in active:
                    self.send_ack(pkt, last_good.get(key, NO_ACK), PacketType.END)
                    continue
                state = active[key]
                data = b"".join(state["parts"][i] for i in sorted(state["parts"]))
                if len(data) != state["total"] or len(state["parts"]) != (pkt.seq):
                    self.send_ack(pkt, state["last"], PacketType.END)
                    self.log.warning("[PROTOCOL][END_INCOMPLETE] msg=%d", pkt.message_id)
                    continue
                self.send_ack(pkt, pkt.seq, PacketType.END)
                delivered.add(key)
                meta = state["meta"]
                del active[key]
                self.stats["useful_bytes_delivered"] += len(data)
                self.log.info("[PROTOCOL][MESSAGE_COMPLETE] msg=%d bytes=%d",
                              pkt.message_id, len(data))
                return meta, data, pkt.session_id, pkt.message_id

    def close(self):
        if self.closed.is_set():
            return
        self.closed.set()
        self.emulator.close()
        self.rx_thread.join(timeout=1.0)
        try:
            self.sock.close()
        except OSError:
            pass
