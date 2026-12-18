"""TCP storage node. Start one instance per backup server with its own directory."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import socketserver
import sys
import tempfile
import threading

# Support both python -m servers.server and direct script execution.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from protocol import (
    ProtocolError, backup_id, canonical_json, checksum, expected_size,
    is_digest, receive_exact, receive_message, send_message,
)


def atomic_write(path, data):
    """Publish a complete file only after its contents have been flushed."""
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as output:
        temp = Path(output.name)
        try:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
            output.close()
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


class Storage:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

    def folder(self, identifier):
        if not is_digest(identifier):
            raise ProtocolError("Invalid backup ID")
        return self.directory / identifier

    def initialize(self, manifest):
        identifier = backup_id(manifest)
        folder = self.folder(identifier)
        folder.mkdir(exist_ok=True)
        atomic_write(folder / "manifest.json", canonical_json(manifest))
        return identifier

    def manifest(self, identifier):
        try:
            manifest = json.loads((self.folder(identifier) / "manifest.json").read_text())
        except (OSError, ValueError) as error:
            raise ProtocolError("Backup manifest not found or unreadable") from error
        if backup_id(manifest) != identifier:
            raise ProtocolError("Stored manifest checksum mismatch")
        return manifest

    def chunk_path(self, identifier, index):
        return self.folder(identifier) / f"chunk-{index:08d}.bin"

    def put(self, identifier, manifest, index, data):
        if len(data) != expected_size(manifest, index) or checksum(data) != manifest["chunks"][index]:
            raise ProtocolError("Chunk checksum or size mismatch")
        atomic_write(self.chunk_path(identifier, index), data)

    def get(self, identifier, manifest, index):
        size = expected_size(manifest, index)
        try:
            with self.chunk_path(identifier, index).open("rb") as part:
                data = part.read(size + 1)
        except OSError as error:
            raise ProtocolError(f"Chunk {index} missing") from error
        if len(data) != size or checksum(data) != manifest["chunks"][index]:
            raise ProtocolError(f"Chunk {index} corrupted")
        return data

    def status(self, identifier, manifest):
        verified = []
        for index in range(len(manifest["chunks"])):
            try:
                self.get(identifier, manifest, index)
            except ProtocolError:
                continue
            verified.append(index)
        return verified

    def finish(self, identifier, manifest):
        whole = hashlib.sha256()
        for index in range(len(manifest["chunks"])):
            whole.update(self.get(identifier, manifest, index))
        if whole.hexdigest() != manifest["sha256"]:
            raise ProtocolError("Whole-file checksum mismatch")


class BackupHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(self.server.timeout_seconds)
        active_id = None
        active_manifest = None
        try:
            while True:
                message = receive_message(self.request)
                action = message.get("op")
                if action == "init":
                    active_manifest = message.get("manifest")
                    active_id = self.server.storage.initialize(active_manifest)
                    verified = self.server.storage.status(active_id, active_manifest)
                    send_message(self.request, {"ok": True, "id": active_id, "verified": verified})
                elif action == "open":
                    active_id = message.get("id")
                    active_manifest = self.server.storage.manifest(active_id)
                    send_message(self.request, {"ok": True, "manifest": active_manifest})
                elif active_id is None:
                    raise ProtocolError("Initialize or open a backup first")
                elif action == "put":
                    index = message.get("index")
                    data = receive_exact(self.request, expected_size(active_manifest, index))
                    self.server.storage.put(active_id, active_manifest, index, data)
                    # An optional one-time failure AFTER durable storage but BEFORE ACK
                    # exercises the ambiguous-ACK case without losing accepted chunks.
                    if self.server.should_interrupt():
                        return
                    send_message(self.request, {"ok": True, "index": index})
                elif action == "get":
                    index = message.get("index")
                    data = self.server.storage.get(active_id, active_manifest, index)
                    send_message(self.request, {"ok": True, "size": len(data)}, data)
                elif action == "finish":
                    self.server.storage.finish(active_id, active_manifest)
                    send_message(self.request, {"ok": True, "sha256": active_manifest["sha256"]})
                else:
                    raise ProtocolError("Unknown operation")
        except (ConnectionError, TimeoutError):
            # An incomplete request is discarded; already committed chunks remain.
            pass
        except (ProtocolError, OSError, ValueError) as error:
            try:
                send_message(self.request, {"ok": False, "error": str(error)})
            except OSError:
                pass


class BackupServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address, directory, timeout=10, interrupt_after=None):
        self.storage = Storage(directory)
        self.timeout_seconds = timeout
        self.interrupt_after = interrupt_after
        self.received = 0
        self.lock = threading.Lock()
        super().__init__(address, BackupHandler)

    def should_interrupt(self):
        with self.lock:
            self.received += 1
            return self.received == self.interrupt_after


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=5001)
    parser.add_argument("--storage-dir", required=True, type=Path)
    parser.add_argument("--timeout", type=float, default=10)
    parser.add_argument("--interrupt-after", type=int,
                        help="Test only: disconnect once after this many accepted chunks")
    args = parser.parse_args()
    if args.timeout <= 0 or (args.interrupt_after is not None and args.interrupt_after <= 0):
        parser.error("timeout and interrupt-after must be positive")
    with BackupServer((args.host, args.port), args.storage_dir,
                      args.timeout, args.interrupt_after) as server:
        print(f"TCP backup server listening at {server.server_address}; storage: {args.storage_dir}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
