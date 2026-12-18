import os
from pathlib import Path
import socket
import tempfile
import threading
import unittest

from client.client import replicate, restore_file, rpc, upload_file
from protocol import ProtocolError, backup_id, build_manifest, checksum, receive_message, send_message
from servers.server import BackupServer
from network.routing import HOSTS, forwarding_table, graph_for, shortest_path


class BackupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.file = self.root / "sample.bin"
        self.file.write_bytes(os.urandom(64 * 1024 * 4 + 123))
        self.manifest = build_manifest(self.file)
        self.identifier = backup_id(self.manifest)
        self.servers = []

    def server(self, name, interrupt_after=None):
        server = BackupServer(("127.0.0.1", 0), self.root / name,
                              timeout=1, interrupt_after=interrupt_after)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        self.servers.append(server)
        self.addCleanup(self.stop_server, server, thread)
        return server

    @staticmethod
    def stop_server(server, thread):
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)

    def upload(self, *servers):
        return upload_file(self.file, [s.server_address for s in servers], retries=2, retry_delay=0.01, timeout=1)

    def test_two_replicas_restore_and_resume_without_retransmitting(self):
        first, second = self.server("one"), self.server("two")
        metrics = self.upload(first, second)
        self.assertTrue(metrics["fully_replicated"])
        self.assertEqual(metrics["completed_replicas"], 2)
        self.assertEqual(metrics["total_chunks"], 5)
        for server in [first, second]:
            self.assertEqual(server.storage.status(self.identifier, self.manifest), list(range(5)))
            server.storage.finish(self.identifier, self.manifest)
        restored = restore_file(self.identifier, self.root / "restored.bin",
                                [first.server_address, second.server_address])
        self.assertEqual(restored.read_bytes(), self.file.read_bytes())
        resumed = self.upload(first, second)
        self.assertTrue(resumed["fully_replicated"])
        self.assertTrue(all(r["sent_chunks"] == 0 for r in resumed["servers"]))
        self.assertTrue(all(r["initial_verified_chunks"] == 5 for r in resumed["servers"]))

    def test_interruption_after_durable_chunk_before_ack(self):
        server = self.server("one", interrupt_after=2)
        report = self.upload(server)
        result = report["servers"][0]
        self.assertTrue(report["fully_replicated"])
        self.assertEqual(result["failures"], 1)
        self.assertEqual(result["attempts"], 2)
        self.assertEqual(result["sent_chunks"], 5)  # durable lost ACK was not retransmitted
        self.assertEqual(len(result["recovery_times_seconds"]), 1)
        self.assertGreater(result["recovery_times_seconds"][0], 0)

    def test_resume_after_failed_run_and_server_restart(self):
        server = self.server("one", interrupt_after=2)
        failed = replicate(self.file, self.manifest, server.server_address, retries=0, timeout=1)
        self.assertFalse(failed["success"])
        restarted = self.server("one")  # new instance, same on-disk data
        result = replicate(self.file, self.manifest, restarted.server_address, retries=0, timeout=1)
        self.assertTrue(result["success"])
        self.assertEqual(result["initial_verified_chunks"], 2)
        self.assertEqual(result["sent_chunks"], 3)

    def test_bad_checksum_and_partial_chunk_are_not_committed(self):
        server = self.server("one")
        with socket.create_connection(server.server_address) as sock:
            rpc(sock, {"op": "init", "manifest": self.manifest})
            send_message(sock, {"op": "put", "index": 0}, b"x" * 65536)
            self.assertFalse(receive_message(sock)["ok"])
        with socket.create_connection(server.server_address) as sock:
            rpc(sock, {"op": "init", "manifest": self.manifest})
            send_message(sock, {"op": "put", "index": 1}, b"incomplete")
        self.assertEqual(server.storage.status(self.identifier, self.manifest), [])
        self.assertTrue(self.upload(server)["fully_replicated"])

    def test_corruption_fallback_and_repair(self):
        first, second = self.server("one"), self.server("two")
        self.assertTrue(self.upload(first, second)["fully_replicated"])
        first.storage.chunk_path(self.identifier, 0).write_bytes(b"bad")
        second.storage.chunk_path(self.identifier, 1).write_bytes(b"bad")
        output = restore_file(self.identifier, self.root / "restored.bin",
                              [first.server_address, second.server_address])
        self.assertEqual(output.read_bytes(), self.file.read_bytes())
        result = self.upload(first, second)
        self.assertTrue(result["fully_replicated"])
        self.assertTrue(all(r["sent_chunks"] == 1 for r in result["servers"]))

    def test_unavailable_replica_is_not_reported_as_success(self):
        first = self.server("one")
        with socket.socket() as closed:
            closed.bind(("127.0.0.1", 0))
            unavailable = closed.getsockname()  # occupied, but not listening
            metrics = upload_file(self.file, [unavailable, first.server_address],
                                  retries=0, timeout=0.2)
        self.assertFalse(metrics["fully_replicated"])
        self.assertEqual(metrics["completed_replicas"], 1)
        self.assertTrue(metrics["servers"][0]["unrecovered_failure"])
        self.assertTrue(metrics["servers"][1]["success"])

    def test_empty_file_and_prevent_overwrite(self):
        self.file.write_bytes(b"")
        server = self.server("one")
        report = self.upload(server)
        self.assertTrue(report["fully_replicated"])
        self.assertEqual(report["total_chunks"], 0)
        dest = self.root / "restored.bin"
        self.assertEqual(restore_file(report["backup_id"], dest, [server.server_address]).read_bytes(), b"")
        with self.assertRaises(FileExistsError):
            restore_file(report["backup_id"], dest, [server.server_address])

    def test_missing_chunk_on_all_replicas_does_not_publish_output(self):
        first, second = self.server("one"), self.server("two")
        self.assertTrue(self.upload(first, second)["fully_replicated"])
        for server in [first, second]:
            server.storage.chunk_path(self.identifier, 2).unlink()
        dest = self.root / "restored.bin"
        with self.assertRaises(ProtocolError):
            restore_file(self.identifier, dest, [first.server_address, second.server_address])
        self.assertFalse(dest.exists())

    def test_manifest_identity_prevents_same_filename_version_collision(self):
        server = self.server("one")
        old = self.upload(server)["backup_id"]
        self.file.write_bytes(b"new version")
        new = self.upload(server)["backup_id"]
        self.assertNotEqual(old, new)
        self.assertEqual(server.storage.manifest(old), self.manifest)
        self.assertEqual(server.storage.manifest(new)["sha256"], checksum(b"new version"))

    def test_restore_failure_if_whole_file_digest_wrong(self):
        server = self.server("one")
        manifest = dict(self.manifest, sha256="0" * 64)
        identifier = backup_id(manifest)
        server.storage.initialize(manifest)
        data = self.file.read_bytes()
        for i in range(len(manifest["chunks"])):
            server.storage.put(identifier, manifest, i, data[i*65536:(i+1)*65536])
        with self.assertRaises(ProtocolError):
            server.storage.finish(identifier, manifest)
        with self.assertRaises(ProtocolError):
            restore_file(identifier, self.root / "bad.bin", [server.server_address])


class RoutingTests(unittest.TestCase):
    def test_shortest_path_and_link_failover_recovery(self):
        switches = {1, 2, 3, 4}
        destination = HOSTS["h2"][0]
        self.assertEqual(shortest_path(graph_for(switches, set()), 1, 4), [1, 2, 4])
        self.assertEqual(forwarding_table(switches, set())[1, destination], 2)
        down = {(1, 2)}
        self.assertEqual(shortest_path(graph_for(switches, down), 1, 4), [1, 3, 4])
        self.assertEqual(forwarding_table(switches, down)[1, destination], 3)
        self.assertEqual(forwarding_table(switches, down)[4, HOSTS["h1"][0]], 2)
        self.assertEqual(forwarding_table(switches, set())[1, destination], 2)
        self.assertIsNone(forwarding_table(switches, {(1, 2), (1, 3)})[1, destination])

    def test_switch_and_host_port_failure(self):
        self.assertEqual(shortest_path(graph_for({1, 3, 4}, set()), 1, 4), [1, 3, 4])
        self.assertIsNone(forwarding_table({1, 2, 3}, set())[1, HOSTS["h2"][0]])
        self.assertIsNone(forwarding_table({1, 2, 3, 4}, {(4, 3)})[1, HOSTS["h2"][0]])


if __name__ == "__main__":
    unittest.main()
