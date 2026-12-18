"""Shared, versioned TCP protocol and backup manifest validation."""

import hashlib
import json
import struct
from pathlib import Path

CHUNK_SIZE = 64 * 1024
MAX_CHUNK_SIZE = 4 * 1024 * 1024
MAX_HEADER = 8 * 1024 * 1024
MAX_CHUNKS = 100_000


class ProtocolError(Exception):
    """Invalid request or failed integrity check."""


def checksum(data):
    return hashlib.sha256(data).hexdigest()


def is_digest(value):
    return isinstance(value, str) and len(value) == 64 and all(
        char in "0123456789abcdef" for char in value
    )


def receive_exact(sock, length):
    data = bytearray()
    while len(data) < length:
        part = sock.recv(length - len(data))
        if not part:
            raise ConnectionError("TCP connection interrupted")
        data.extend(part)
    return bytes(data)


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def send_message(sock, message, payload=b""):
    header = canonical_json(message)
    if len(header) > MAX_HEADER:
        raise ProtocolError("Message header too large")
    sock.sendall(struct.pack("!I", len(header)) + header)
    if payload:
        sock.sendall(payload)


def receive_message(sock):
    size = struct.unpack("!I", receive_exact(sock, 4))[0]
    if not 0 < size <= MAX_HEADER:
        raise ProtocolError("Invalid message length")
    try:
        message = json.loads(receive_exact(sock, size))
    except (ValueError, UnicodeError) as error:
        raise ProtocolError("Invalid JSON header") from error
    if not isinstance(message, dict):
        raise ProtocolError("Expected JSON object")
    return message


def validate_manifest(manifest):
    if not isinstance(manifest, dict):
        raise ProtocolError("Invalid manifest")
    required = {"version", "filename", "size", "chunk_size", "chunks", "sha256"}
    if set(manifest) != required or manifest["version"] != 1:
        raise ProtocolError("Unsupported manifest")
    name, size, chunk_size = (
        manifest["filename"], manifest["size"], manifest["chunk_size"]
    )
    if (
        not isinstance(name, str)
        or not name
        or name in {".", ".."}
        or "/" in name
        or "\\" in name
        or "\x00" in name
        or len(name.encode("utf-8")) > 255
    ):
        raise ProtocolError("Invalid filename")
    if type(size) is not int or size < 0:
        raise ProtocolError("Invalid file size")
    if type(chunk_size) is not int or not 0 < chunk_size <= MAX_CHUNK_SIZE:
        raise ProtocolError("Invalid chunk size")
    count = (size + chunk_size - 1) // chunk_size
    chunks = manifest["chunks"]
    if not isinstance(chunks, list) or count > MAX_CHUNKS or len(chunks) != count:
        raise ProtocolError("Invalid chunk count")
    if not is_digest(manifest["sha256"]) or not all(map(is_digest, chunks)):
        raise ProtocolError("Invalid SHA-256 checksum")


def backup_id(manifest):
    validate_manifest(manifest)
    return checksum(canonical_json(manifest))


def expected_size(manifest, index):
    if type(index) is not int or not 0 <= index < len(manifest["chunks"]):
        raise ProtocolError("Invalid chunk index")
    return min(manifest["chunk_size"], manifest["size"] - index * manifest["chunk_size"])


def build_manifest(filepath, chunk_size=CHUNK_SIZE):
    if type(chunk_size) is not int or not 0 < chunk_size <= MAX_CHUNK_SIZE:
        raise ValueError("Invalid chunk size")
    filepath = Path(filepath)
    chunks = []
    whole = hashlib.sha256()
    size = 0
    with filepath.open("rb") as source:
        while data := source.read(chunk_size):
            chunks.append(checksum(data))
            if len(chunks) > MAX_CHUNKS:
                raise ProtocolError("File exceeds maximum supported chunk count")
            size += len(data)
            whole.update(data)
    manifest = {
        "version": 1, "filename": filepath.name, "size": size,
        "chunk_size": chunk_size, "chunks": chunks, "sha256": whole.hexdigest(),
    }
    validate_manifest(manifest)
    return manifest
