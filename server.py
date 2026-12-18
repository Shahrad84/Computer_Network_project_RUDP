#!/usr/bin/env python3
import argparse
import os
import socket
import sys
from config import add_common_arguments, validate_args
from logger_setup import configure_logging
from transport import RUDPEndpoint, TransferError
from protocol import ReliableTransfer
from application import save_received

def main():
    parser = argparse.ArgumentParser(description="RUDP Server (UDP only)")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--bind-ip", default="127.0.0.1")
    add_common_arguments(parser)
    args = parser.parse_args()
    try:
        validate_args(args)
    except ValueError as e:
        parser.error(str(e))
    log, log_path = configure_logging("server")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((args.bind_ip, args.port))
    print(f"RUDP server listening on {args.bind_ip}:{args.port}")
    print(f"Log: {log_path}")
    peer = None
    endpoint = None
    try:
        # One-client phase-1 design: first valid datagram identifies the peer.
        sock.settimeout(None)
        while True:
            raw, addr = sock.recvfrom(65535)
            from packet import Packet
            try:
                pkt = Packet.decode(raw)
            except ValueError:
                log.warning("[SERVER] Ignored invalid initial datagram from %s", addr)
                continue
            if pkt.packet_type.name == "START":
                peer = addr
                # Recreate endpoint on the same bound socket. Its receiver thread
                # consumes the already-arrived START via a small inbox injection.
                endpoint = RUDPEndpoint(sock, peer, args, log, "server")
                endpoint.inbox.put(pkt)
                break
        transfer = ReliableTransfer(endpoint, pkt.session_id, args.payload_size)
        print("Logical session established.")
        while True:
            # Receive one complete client message. A CLOSE is handled separately below.
            item = endpoint.receive_message()
            if item is None:
                print("[SERVER] Client closed the logical session.")
                break
            meta, data, session_id, message_id = item
            from application import parse_metadata
            kind, filename = parse_metadata(meta)
            if kind == "text":
                text = data.decode("utf-8", errors="replace")
                print(f"\n[CLIENT TEXT] {text}")
                response = f"Server received text ({len(data)} bytes)."
            else:
                path = save_received(filename, data)
                print(f"\n[CLIENT FILE] saved: {path} ({len(data)} bytes)")
                response = f"Server received file '{os.path.basename(path)}' ({len(data)} bytes)."
            # Server response is itself a reliable application message.
            response_id = message_id + 0x40000000
            transfer.send_message(response_id, response.encode("utf-8"), "text")
            print("[SERVER] Reliable response sent; waiting for next client message.")
    except (KeyboardInterrupt, TransferError, OSError) as exc:
        print(f"\nServer stopped: {exc}")
        log.error("[SERVER][STOP] %s", exc)
    finally:
        if endpoint:
            endpoint.close()
        else:
            sock.close()

if __name__ == "__main__":
    main()
