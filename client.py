#!/usr/bin/env python3
import argparse
import socket
import sys
import secrets
from config import add_common_arguments, validate_args
from logger_setup import configure_logging
from transport import RUDPEndpoint, TransferError
from connection import Connection
from protocol import ReliableTransfer
from application import load_text, load_file

def main():
    parser = argparse.ArgumentParser(description="RUDP Client (UDP only)")
    parser.add_argument("--server-ip", required=True)
    parser.add_argument("--server-port", type=int, required=True)
    parser.add_argument("--local-ip", default="127.0.0.1")
    parser.add_argument("--local-port", type=int, default=0)
    add_common_arguments(parser)
    args = parser.parse_args()
    try:
        validate_args(args)
    except ValueError as e:
        parser.error(str(e))
    log, log_path = configure_logging("client")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((args.local_ip, args.local_port))
    peer = (args.server_ip, args.server_port)
    endpoint = RUDPEndpoint(sock, peer, args, log, "client")
    connection = Connection(endpoint)
    transfer = ReliableTransfer(endpoint, connection.session_id, args.payload_size)
    try:
        connection.open()
        print(f"Connected logically to {peer[0]}:{peer[1]}")
        print(f"Log: {log_path}")
        while True:
            try:
                command = input("rudp> ").strip()
            except EOFError:
                command = "exit"
            if not command:
                continue
            if command == "exit":
                connection.close()
                print("Connection closed.")
                break
            if command.startswith("text "):
                try:
                    data = load_text(command[5:])
                    kind, filename = "text", ""
                except ValueError as e:
                    print(f"Error: {e}")
                    continue
            elif command.startswith("file "):
                try:
                    data, filename = load_file(command[5:].strip())
                    kind = "file"
                except ValueError as e:
                    print(f"Error: {e}")
                    continue
            else:
                print("Commands: text <message> | file <path> | exit")
                continue
            message_id = connection.new_message_id()
            try:
                transfer.send_message(message_id, data, kind, filename)
                print("[CLIENT] Upload completed. Waiting for reliable server response...")
                response = transfer.receive_message()
                print("[SERVER RESPONSE]", response["data"].decode("utf-8", errors="replace"))
            except TransferError as e:
                print(f"[TRANSFER FAILED] {e}")
                log.error("[CLIENT][TRANSFER_FAILED] %s", e)
                break
    except (KeyboardInterrupt, TransferError, OSError) as exc:
        print(f"\nClient stopped: {exc}")
        log.error("[CLIENT][STOP] %s", exc)
    finally:
        endpoint.close()

if __name__ == "__main__":
    main()
