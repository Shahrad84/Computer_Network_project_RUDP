"""Application message metadata and file/text helpers."""
import os
import struct
from config import MAX_TEXT, MAX_FILE

# Metadata: kind(1 byte: 1=text, 2=file), filename length(2), filename UTF-8.
_META_HEAD = struct.Struct("!BH")

def make_metadata(kind, filename=""):
    name = filename.encode("utf-8")
    if len(name) > 4096:
        raise ValueError("Filename is too long")
    code = 1 if kind == "text" else 2
    return _META_HEAD.pack(code, len(name)) + name

def parse_metadata(raw):
    if len(raw) < _META_HEAD.size:
        raise ValueError("Invalid START metadata")
    code, n = _META_HEAD.unpack(raw[:_META_HEAD.size])
    if len(raw) != _META_HEAD.size + n:
        raise ValueError("Invalid filename metadata length")
    name = raw[_META_HEAD.size:].decode("utf-8", errors="strict")
    if code == 1:
        return "text", ""
    if code == 2:
        return "file", os.path.basename(name) or "received_file"
    raise ValueError("Unknown application message type")

def load_text(message):
    data = message.encode("utf-8")
    if not data:
        raise ValueError("Empty text messages are not allowed")
    if len(data) > MAX_TEXT:
        raise ValueError("Text message exceeds 64 KiB")
    return data

def load_file(path):
    if not os.path.isfile(path):
        raise ValueError(f"File not found: {path}")
    size = os.path.getsize(path)
    if size == 0:
        raise ValueError("Empty files are not allowed")
    if size > MAX_FILE:
        raise ValueError("File exceeds 5 MiB")
    with open(path, "rb") as f:
        return f.read(), os.path.basename(path)

def save_received(filename, data, directory="received"):
    os.makedirs(directory, exist_ok=True)
    safe = os.path.basename(filename) or "received_file"
    target = os.path.join(directory, safe)
    root, ext = os.path.splitext(safe)
    counter = 1
    while os.path.exists(target):
        target = os.path.join(directory, f"{root}_{counter}{ext}")
        counter += 1
    with open(target, "wb") as f:
        f.write(data)
    return target
