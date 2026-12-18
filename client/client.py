"""Replicate and restore checksummed chunks over TCP with resumable transfers."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from protocol import (
    CHUNK_SIZE, ProtocolError, backup_id, build_manifest, checksum, expected_size,
    is_digest, receive_exact, receive_message, send_message,
)

STORAGE_NODES = [("10.0.0.2", 5001), ("10.0.0.3", 5001)]


def endpoint(server):
    return f"{server[0]}:{server[1]}"


def rpc(sock, message, payload=b""):
    send_message(sock, message, payload)
    result = receive_message(sock)
    if result.get("ok") is not True:
        raise ProtocolError(result.get("error", "Request failed"))
    return result


def replicate(filepath, manifest, server, retries=5, retry_delay=0.5, timeout=5, chunk_delay=0):
    """Reconnect, query durable verified chunks and transmit only missing ones."""
    identifier = backup_id(manifest)
    start = time.perf_counter()
    failure_at = None
    recoveries = []
    attempts = sent_bytes = sent_chunks = failures = 0
    resumed = None
    error_message = None
    for attempt in range(retries + 1):
        attempts += 1
        try:
            with socket.create_connection(server, timeout=timeout) as sock, Path(filepath).open("rb") as source:
                status = rpc(sock, {"op": "init", "manifest": manifest})
                if status.get("id") != identifier:
                    raise ProtocolError("Server returned an unexpected backup ID")
                verified = set(status["verified"])
                if any(type(i) is not int or not 0 <= i < len(manifest["chunks"]) for i in verified):
                    raise ProtocolError("Invalid verified chunk list")
                if resumed is None:
                    resumed = len(verified)
                for index, digest in enumerate(manifest["chunks"]):
                    if index in verified:
                        continue
                    source.seek(index * manifest["chunk_size"])
                    data = source.read(expected_size(manifest, index))
                    if len(data) != expected_size(manifest, index) or checksum(data) != digest:
                        raise ProtocolError("Source file changed after manifest creation")
                    # Count attempted payload bytes, including uncertain ACKs.
                    sent_bytes += len(data)
                    sent_chunks += 1
                    result = rpc(sock, {"op": "put", "index": index}, data)
                    if result.get("index") != index:
                        raise ProtocolError("Invalid chunk acknowledgement")
                    if failure_at is not None:
                        recoveries.append(time.perf_counter() - failure_at)
                        failure_at = None
                    if chunk_delay:
                        time.sleep(chunk_delay)
                result = rpc(sock, {"op": "finish"})
                if result.get("sha256") != manifest["sha256"]:
                    raise ProtocolError("Server whole-file checksum mismatch")
                if failure_at is not None:
                    recoveries.append(time.perf_counter() - failure_at)
                    failure_at = None
                error_message = None
                break
        except (OSError, ProtocolError) as error:
            error_message = str(error)
            failures += 1
            if failure_at is None:
                failure_at = time.perf_counter()
            print(f"{endpoint(server)}: attempt {attempt+1} interrupted: {error}", file=sys.stderr, flush=True)
            if attempt < retries:
                time.sleep(retry_delay)
    elapsed = time.perf_counter() - start
    return {
        "server": endpoint(server), "success": error_message is None,
        "attempts": attempts, "failures": failures, "initial_verified_chunks": resumed,
        "sent_chunks": sent_chunks, "attempted_payload_bytes": sent_bytes,
        "elapsed_seconds": elapsed,
        "payload_mbps": sent_bytes * 8 / elapsed / 1_000_000,
        "recovery_times_seconds": recoveries,
        "unrecovered_failure": failure_at is not None,
        "error": error_message,
    }


def upload_file(filepath, servers=STORAGE_NODES, chunk_size=CHUNK_SIZE, **options):
    start = time.perf_counter()
    manifest = build_manifest(filepath, chunk_size)
    identifier = backup_id(manifest)
    results = []
    transfer_start = time.perf_counter()
    for server in servers:
        print(f"Replicating to {endpoint(server)}", flush=True)
        result = replicate(filepath, manifest, server, **options)
        results.append(result)
        print(f"  {'verified' if result['success'] else 'incomplete'}; "
              f"{result['sent_chunks']} attempted chunks; {result['payload_mbps']:.3f} Mbps", flush=True)
    elapsed = time.perf_counter() - transfer_start
    completed = sum(result["success"] for result in results)
    return {
        "backup_id": identifier, "filename": manifest["filename"], "file_size_bytes": manifest["size"],
        "sha256": manifest["sha256"], "chunk_size_bytes": chunk_size,
        "total_chunks": len(manifest["chunks"]), "completed_replicas": completed,
        "requested_replicas": len(servers), "fully_replicated": completed == len(servers),
        "transfer_seconds": elapsed, "total_seconds": time.perf_counter() - start,
        "aggregate_payload_mbps": sum(r["attempted_payload_bytes"] for r in results) * 8 / elapsed / 1_000_000 if elapsed else 0,
        "servers": results,
    }


def restore_file(identifier, output=None, servers=STORAGE_NODES, timeout=5, overwrite=False):
    if not is_digest(identifier):
        raise ProtocolError("Invalid backup ID")
    connections = {}
    manifest = None

    def open_replica(server):
        conn = socket.create_connection(server, timeout=timeout)
        try:
            candidate = rpc(conn, {"op": "open", "id": identifier})["manifest"]
            if backup_id(candidate) != identifier:
                raise ProtocolError("Manifest does not match backup ID")
        except BaseException:
            conn.close()
            raise
        connections[server] = conn
        return candidate

    try:
        for server in servers:
            try:
                manifest = open_replica(server)
                break
            except (OSError, ProtocolError):
                continue
        if manifest is None:
            raise ProtocolError("No reachable server has the requested manifest")
        output = Path(output) if output else Path("restored-files") / manifest["filename"]
        if output.exists() and not overwrite:
            raise FileExistsError(f"Output already exists: {output}; use --overwrite")
        output.parent.mkdir(parents=True, exist_ok=True)
        whole = hashlib.sha256()
        with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as restored:
            temporary = Path(restored.name)
            try:
                for index, digest in enumerate(manifest["chunks"]):
                    # Prefer an already-connected healthy replica. If it cannot
                    # supply this chunk, try every other replica, reconnecting
                    # a previous failure if needed (partial replicas may differ).
                    order = sorted(servers, key=lambda server: server not in connections)
                    for server in order:
                        try:
                            if server not in connections:
                                open_replica(server)
                            sock = connections[server]
                            info = rpc(sock, {"op": "get", "index": index})
                            size = expected_size(manifest, index)
                            if info.get("size") != size:
                                raise ProtocolError("Unexpected chunk size")
                            data = receive_exact(sock, size)
                            if checksum(data) != digest:
                                raise ProtocolError("Restore chunk checksum mismatch")
                        except (OSError, ProtocolError):
                            failed = connections.pop(server, None)
                            if failed is not None:
                                failed.close()
                            continue
                        restored.write(data)
                        whole.update(data)
                        break
                    else:
                        raise ProtocolError(f"No valid replica of chunk {index} is available")
                if whole.hexdigest() != manifest["sha256"]:
                    raise ProtocolError("Restored file checksum mismatch")
                restored.close()
                if overwrite:
                    temporary.replace(output)
                else:
                    # Publish atomically without overwriting an existing file.
                    os.link(temporary, output)
            finally:
                temporary.unlink(missing_ok=True)
        return output
    finally:
        for conn in connections.values():
            conn.close()


def parse_server(value):
    try:
        host, port = value.rsplit(":", 1)
        port = int(port)
        if not host or not 1 <= port <= 65535:
            raise ValueError
        return host, port
    except ValueError as error:
        raise argparse.ArgumentTypeError("Expected HOST:PORT") from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    upload = sub.add_parser("upload", help="Upload or resume a backup")
    upload.add_argument("file", type=Path)
    upload.add_argument("--chunk-size", type=int, default=CHUNK_SIZE)
    upload.add_argument("--retries", type=int, default=5)
    upload.add_argument("--retry-delay", type=float, default=0.5)
    upload.add_argument("--chunk-delay", type=float, default=0, help="Optional demo delay per acknowledged chunk")
    upload.add_argument("--metrics", type=Path, help="Write a JSON measurement report")
    restore = sub.add_parser("restore", help="Restore and verify by backup ID")
    restore.add_argument("backup_id")
    restore.add_argument("--output", type=Path)
    restore.add_argument("--overwrite", action="store_true")
    for command in (upload, restore):
        command.add_argument("--server", action="append", type=parse_server, help="HOST:PORT (repeat for replicas)")
        command.add_argument("--timeout", type=float, default=5)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    servers = list(dict.fromkeys(args.server or STORAGE_NODES))
    try:
        if args.command == "upload":
            if args.retries < 0 or min(args.retry_delay, args.chunk_delay) < 0:
                parser.error("retries and delays cannot be negative")
            metrics = upload_file(args.file, servers, args.chunk_size, retries=args.retries,
                                  retry_delay=args.retry_delay, timeout=args.timeout, chunk_delay=args.chunk_delay)
            print(json.dumps(metrics, indent=2))
            if args.metrics:
                args.metrics.parent.mkdir(parents=True, exist_ok=True)
                args.metrics.write_text(json.dumps(metrics, indent=2) + "\n")
            return 0 if metrics["fully_replicated"] else 1
        path = restore_file(args.backup_id, args.output, servers, args.timeout, args.overwrite)
        print(f"Restored and SHA-256 verified: {path}")
        return 0
    except (OSError, ValueError, ProtocolError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
