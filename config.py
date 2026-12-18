"""Shared protocol constants and command-line configuration helpers."""
import argparse
import os

DEFAULT_PAYLOAD = 1024
MIN_PAYLOAD = 64
MAX_PAYLOAD = 1024
MAX_TEXT = 64 * 1024
MAX_FILE = 5 * 1024 * 1024
DEFAULT_TIMEOUT_MS = 500
DEFAULT_MAX_RETRIES = 10
MAGIC = b"RUDP"
VERSION = 1

def add_common_arguments(parser):
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_MS,
                        help="ACK timeout in milliseconds (default: 500)")
    parser.add_argument("--max-retries", type=int, default=DEFAULT_MAX_RETRIES,
                        help="Maximum retransmissions per packet (default: 10)")
    parser.add_argument("--payload-size", type=int, default=DEFAULT_PAYLOAD,
                        help="DATA payload size, 64..1024 bytes (default: 1024)")
    parser.add_argument("--seed", type=int, default=None,
                        help="Random emulator seed")
    parser.add_argument("--loss", type=float, default=0.0,
                        help="Random DATA loss probability, 0..1")
    parser.add_argument("--ack-loss", type=float, default=0.0,
                        help="Random ACK loss probability, 0..1")
    parser.add_argument("--delay-prob", type=float, default=0.0,
                        help="Random delay probability, 0..1")
    parser.add_argument("--delay-ms", type=int, default=0,
                        help="Delay duration in milliseconds")
    parser.add_argument("--duplicate-prob", type=float, default=0.0,
                        help="Random duplication probability, 0..1")
    parser.add_argument("--corrupt-prob", type=float, default=0.0,
                        help="Random corruption probability, 0..1")
    parser.add_argument("--outage-after-ms", type=int, default=0,
                        help="Drop all outgoing packets for this initial interval")
    parser.add_argument("--permanent-outage-after-ms", type=int, default=0,
                        help="Start permanent outgoing outage after this many ms (0 disables)")
    parser.add_argument("--outage-after-data-index", type=int, default=0,
                        help="Start temporary outage after DATA packet N (1-based)")
    parser.add_argument("--outage-duration-ms", type=int, default=0,
                        help="Duration of transfer-relative temporary outage")
    parser.add_argument("--permanent-outage-after-data-index", type=int, default=0,
                        help="Start permanent outage after DATA packet N (1-based)")
    parser.add_argument("--drop-data-index", type=int, default=0,
                        help="Drop DATA packet N (1-based; 0 disables)")
    parser.add_argument("--drop-data-attempts", type=int, default=1,
                        help="How many initial transmissions of selected DATA packet to drop")
    parser.add_argument("--drop-start-first", action="store_true",
                        help="Drop the first outgoing START packet")
    parser.add_argument("--drop-end-first", action="store_true",
                        help="Drop the first outgoing END packet")
    parser.add_argument("--drop-ack-index", type=int, default=0,
                        help="Drop first ACK for DATA packet N (1-based; 0 disables)")
    parser.add_argument("--duplicate-data-index", type=int, default=0,
                        help="Duplicate first transmission of DATA packet N")
    parser.add_argument("--duplicate-ack-index", type=int, default=0,
                        help="Duplicate first ACK for DATA packet N")
    parser.add_argument("--corrupt-data-index", type=int, default=0,
                        help="Corrupt first transmission of DATA packet N")
    parser.add_argument("--corrupt-ack-index", type=int, default=0,
                        help="Corrupt first ACK for DATA packet N")
    parser.add_argument("--delay-data-index", type=int, default=0,
                        help="Delay first transmission of DATA packet N")
    parser.add_argument("--delay-ack-index", type=int, default=0,
                        help="Delay first ACK for DATA packet N")

def validate_args(args):
    if not 1 <= args.timeout <= 60000:
        raise ValueError("--timeout must be between 1 and 60000 ms")
    if not 0 <= args.max_retries <= 1000:
        raise ValueError("--max-retries must be between 0 and 1000")
    if not MIN_PAYLOAD <= args.payload_size <= MAX_PAYLOAD:
        raise ValueError("--payload-size must be between 64 and 1024")
    for name in ("loss", "ack_loss", "delay_prob", "duplicate_prob", "corrupt_prob"):
        value = getattr(args, name)
        if not 0.0 <= value <= 1.0:
            raise ValueError(f"--{name.replace('_','-')} must be between 0 and 1")
    if args.delay_ms < 0:
        raise ValueError("--delay-ms cannot be negative")
