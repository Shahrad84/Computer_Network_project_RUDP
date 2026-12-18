"""In-process unreliable-channel emulator. It never repairs packets."""
import heapq
import logging
import random
import socket
import threading
import time
from packet import PacketType, peek_header, corrupt_packet

class NetworkEmulator:
    def __init__(self, sock, logger, args, direction):
        self.sock = sock
        self.log = logger
        self.args = args
        self.direction = direction
        self.rng = random.Random(args.seed)
        self.started = time.monotonic()
        self.cv = threading.Condition()
        self.queue = []
        self.counter = 0
        self.closed = False
        self.seen_rules = set()
        self.data_tx_counts = {}
        self.ack_tx_counts = {}
        self.outage_until = 0.0
        self.permanent_outage = False
        self.outage_triggered = False
        self.worker = threading.Thread(target=self._worker, daemon=True,
                                       name=f"emulator-{direction}")
        self.worker.start()

    def _once(self, key):
        if key in self.seen_rules:
            return False
        self.seen_rules.add(key)
        return True

    def _worker(self):
        while True:
            with self.cv:
                while not self.queue and not self.closed:
                    self.cv.wait()
                if self.closed and not self.queue:
                    return
                due, _, raw, addr, label = self.queue[0]
                wait = due - time.monotonic()
                if wait > 0:
                    self.cv.wait(wait)
                    continue
                heapq.heappop(self.queue)
            try:
                self.sock.sendto(raw, addr)
                self.log.info("[EMULATOR][SEND] %s %s bytes=%d", self.direction, label, len(raw))
            except OSError as exc:
                self.log.warning("[EMULATOR][SOCKET_ERROR] %s", exc)

    def send(self, raw: bytes, addr):
        pkt = peek_header(raw)
        kind = pkt.packet_type if pkt else None
        seq = pkt.seq if pkt else -1
        ack = pkt.ack if pkt else -1
        is_data = kind == PacketType.DATA
        is_ack = kind == PacketType.ACK
        if is_data:
            self.data_tx_counts[seq] = self.data_tx_counts.get(seq, 0) + 1
            # Project's scenario index is one-based; sequence numbers are zero-based.
            index = seq + 1
            attempt = self.data_tx_counts[seq]
        elif is_ack:
            self.ack_tx_counts[ack] = self.ack_tx_counts.get(ack, 0) + 1
            index = ack + 1 if ack != 0xFFFFFFFF else 0
            attempt = self.ack_tx_counts[ack]
        else:
            index, attempt = 0, 1

        if is_data or is_ack:
            if (self.args.permanent_outage_after_data_index and
                index >= self.args.permanent_outage_after_data_index):
                self.permanent_outage = True
            if (self.args.outage_after_data_index and
                index >= self.args.outage_after_data_index and not self.outage_triggered):
                self.outage_until = time.monotonic() + self.args.outage_duration_ms / 1000.0
                self.outage_triggered = True
                self.log.warning("[EMULATOR][OUTAGE_START] duration_ms=%d",
                                 self.args.outage_duration_ms)

        elapsed_ms = (time.monotonic() - self.started) * 1000
        if self.args.permanent_outage_after_ms and elapsed_ms >= self.args.permanent_outage_after_ms:
            self.log.warning("[EMULATOR][PERMANENT_OUTAGE] %s", self.direction)
            return
        if self.args.outage_after_ms and elapsed_ms < self.args.outage_after_ms:
            self.log.warning("[EMULATOR][OUTAGE_DROP] %s", self.direction)
            return

        if self.permanent_outage:
            self.log.warning("[EMULATOR][PERMANENT_OUTAGE] %s", self.direction)
            return
        if time.monotonic() < self.outage_until:
            self.log.warning("[EMULATOR][OUTAGE_DROP] %s", self.direction)
            return
        if is_data and index == self.args.drop_data_index and attempt <= self.args.drop_data_attempts:
            self.log.warning("[EMULATOR][PACKET_LOSS] DATA seq=%d attempt=%d", seq, attempt)
            return
        if kind == PacketType.START and self.args.drop_start_first and self._once(("start",)):
            self.log.warning("[EMULATOR][START_LOSS]")
            return
        if kind == PacketType.END and self.args.drop_end_first and self._once(("end",)):
            self.log.warning("[EMULATOR][END_LOSS]")
            return
        if is_ack and index == self.args.drop_ack_index and attempt == 1:
            self.log.warning("[EMULATOR][ACK_LOSS] ACK ack=%d", ack)
            return

        probability = self.args.loss if is_data else self.args.ack_loss if is_ack else 0.0
        if probability and self.rng.random() < probability:
            self.log.warning("[EMULATOR][RANDOM_LOSS] type=%s seq=%d ack=%d",
                             getattr(kind, "name", "UNKNOWN"), seq, ack)
            return

        copies = 1
        if is_data and index == self.args.duplicate_data_index and attempt == 1:
            copies = 2
        elif is_ack and index == self.args.duplicate_ack_index and attempt == 1:
            copies = 2
        elif self.args.duplicate_prob and self.rng.random() < self.args.duplicate_prob:
            copies = 2

        should_corrupt = ((is_data and index == self.args.corrupt_data_index and attempt == 1)
                          or (is_ack and index == self.args.corrupt_ack_index and attempt == 1))
        if not should_corrupt and self.args.corrupt_prob:
            should_corrupt = self.rng.random() < self.args.corrupt_prob
        if should_corrupt:
            raw = corrupt_packet(raw)
            self.log.warning("[EMULATOR][CORRUPTION] type=%s index=%d",
                             getattr(kind, "name", "UNKNOWN"), index)

        delay = 0
        if ((is_data and index == self.args.delay_data_index and attempt == 1)
            or (is_ack and index == self.args.delay_ack_index and attempt == 1)):
            delay = self.args.delay_ms
        elif self.args.delay_prob and self.rng.random() < self.args.delay_prob:
            delay = self.args.delay_ms
        if delay:
            self.log.warning("[EMULATOR][DELAY] %d ms type=%s index=%d",
                             delay, getattr(kind, "name", "UNKNOWN"), index)

        label = getattr(kind, "name", "UNKNOWN")
        with self.cv:
            for copy_no in range(copies):
                self.counter += 1
                due = time.monotonic() + delay / 1000.0
                if copy_no:
                    due += 0.001
                    self.log.warning("[EMULATOR][DUPLICATION] %s index=%d", label, index)
                heapq.heappush(self.queue, (due, self.counter, raw, addr, label))
            self.cv.notify()

    def close(self):
        with self.cv:
            self.closed = True
            self.cv.notify_all()
        self.worker.join(timeout=1.0)
