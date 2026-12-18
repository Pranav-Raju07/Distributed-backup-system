"""Launch a Mininet diamond network or run an automated failover demonstration."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from mininet.net import Mininet
from mininet.node import RemoteController, OVSSwitch
from mininet.cli import CLI
from mininet.log import setLogLevel, info
from mininet.link import TCLink

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from network.routing import HOSTS, LINKS

ROOT = Path(__file__).resolve().parents[1]


def create_topology(bandwidth=10, delay="2ms"):
    net = Mininet(controller=None, switch=OVSSwitch, link=TCLink, autoSetMacs=False)
    net.addController("c0", controller=RemoteController, ip="127.0.0.1", port=6653)
    switches = {number: net.addSwitch(f"s{number}", dpid=f"{number:016x}",
                                      protocols="OpenFlow13", failMode="secure")
                for number in range(1, 5)}
    for name, (mac, ip, switch, port) in HOSTS.items():
        host = net.addHost(name, ip=ip + "/24", mac=mac)
        net.addLink(host, switches[switch], port1=0, port2=port, bw=bandwidth, delay=delay)
    for left, left_port, right, right_port in LINKS:
        net.addLink(switches[left], switches[right], port1=left_port, port2=right_port,
                    bw=bandwidth, delay=delay)
    return net


def probe(host, destination, timeout=15):
    start = time.perf_counter()
    while time.perf_counter() - start < timeout:
        process = host.popen(["ping", "-c", "1", "-W", "1", destination],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if process.wait() == 0:
            return time.perf_counter() - start
    return None


def failure_demo(net, filepath, metrics_path, fail_after):
    """Bring a real Mininet link down during a deliberately throttled backup."""
    h1, h2, h3 = net.get("h1", "h2", "h3")
    filepath, metrics_path = filepath.resolve(), metrics_path.resolve()
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    if filepath.stat().st_size < 1024 * 1024:
        raise ValueError("Use a file of at least 1 MiB for the failure demo")
    if probe(h1, HOSTS["h2"][1]) is None or probe(h1, HOSTS["h3"][1]) is None:
        raise RuntimeError("Network not ready; verify that the SDN controller is running")
    # Fresh per-run storage makes repeat demonstrations transfer actual bytes.
    run_dir = Path(tempfile.mkdtemp(prefix="demo-data-", dir=metrics_path.parent))
    processes = []
    upload = None
    try:
        for host, directory in ((h2, "backup-data-server1"), (h3, "backup-data-server2")):
            processes.append(host.popen([sys.executable, str(ROOT / "servers/server.py"),
                                         "--storage-dir", str(run_dir / directory)]))
        time.sleep(0.5)
        transfer_metrics = metrics_path.with_name(metrics_path.stem + "-transfer.json")
        transfer_metrics.unlink(missing_ok=True)
        upload = h1.popen([sys.executable, str(ROOT / "client/client.py"), "upload", str(filepath),
                           "--chunk-delay", "0.1", "--timeout", "3", "--retries", "12",
                           "--metrics", str(transfer_metrics)])
        deadline = time.perf_counter() + 60
        while not any((run_dir / "backup-data-server1").glob("*/chunk-*.bin")):
            if upload.poll() is not None or time.perf_counter() >= deadline:
                raise RuntimeError("First upload chunk did not arrive")
            time.sleep(0.05)
        time.sleep(fail_after)
        if upload.poll() is not None:
            raise RuntimeError("Upload exited before failure; use a larger file or shorter fail-after")
        started = time.perf_counter()
        net.configLinkStatus("s1", "s2", "down")
        info("*** Failed active path: s1-s2; probing alternate path\n")
        recovery = probe(h1, HOSTS["h2"][1])
        if recovery is not None:
            recovery = time.perf_counter() - started
        status = upload.wait()
        if not transfer_metrics.exists():
            raise RuntimeError(f"Client exited with status {status} without metrics")
        report = json.loads(transfer_metrics.read_text())
        report["path_failure"] = {
            "failed_link": "s1-s2", "alternate_path": "s1-s3-s4",
            "connectivity_recovery_seconds": recovery,
            "probe_destination": HOSTS["h2"][1],
            "probe_timeout_seconds": 15, "upload_exit_status": status,
            "backup_storage": str(run_dir),
        }
        metrics_path.write_text(json.dumps(report, indent=2) + "\n")
        info(f"*** Measurement report: {metrics_path}\n")
        if recovery is None or status != 0:
            raise RuntimeError("Path recovery or replication failed; inspect the report")
    finally:
        net.configLinkStatus("s1", "s2", "up")
        for process in ([upload] if upload is not None else []) + processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bandwidth", type=float, default=10, help="Per-link bandwidth in Mbps")
    parser.add_argument("--delay", default="2ms")
    parser.add_argument("--demo", type=Path, help="Run failure demo on a file instead of opening the CLI")
    parser.add_argument("--fail-after", type=float, default=1.0)
    parser.add_argument("--metrics", type=Path, default=Path("metrics/failover.json"))
    args = parser.parse_args()
    if args.bandwidth <= 0 or args.fail_after < 0:
        parser.error("bandwidth must be positive and fail-after nonnegative")
    setLogLevel("info")
    net = create_topology(args.bandwidth, args.delay)
    try:
        net.start()
        net.staticArp()
        if args.demo:
            failure_demo(net, args.demo, args.metrics, args.fail_after)
        else:
            info("*** Network ready. Use pingall, link s1 s2 down/up, and host commands.\n")
            CLI(net)
    finally:
        net.stop()


if __name__ == "__main__":
    main()
