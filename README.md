# Distributed Backup System

A Python-based distributed file backup system using TCP sockets, Mininet,
Open vSwitch and an OpenFlow 1.3 SDN controller. The client splits files
into checksummed chunks, replicates them to separate storage nodes, and
resumes interrupted backups without retransmitting verified chunks.

## Implemented features

| Requirement | Implementation |
|---|---|
| TCP file transfer | Length-prefixed JSON messages and binary payloads over TCP; exact reads, acknowledgements and timeouts |
| File chunking | 64 KiB by default; configurable via `--chunk-size` |
| Integrity | SHA-256 per chunk, entire file, and versioned manifest; verification on upload, resume and restore |
| Interrupted-transfer recovery | Durable atomic chunk writes, retry/reconnect, server-side verified-chunk inventory |
| Multiple backup servers | Full independent replicas, distinct storage directories, and explicit degraded-backup reporting |
| Network path selection | Deterministic shortest-hop BFS on the live links of the diamond |
| Path failure simulation | Mininet link down/up commands; automated active-transfer failover demo |
| Performance measurements | JSON reports with payload throughput, attempts, TCP recovery times and connectivity recovery |

Restoration can obtain different chunks from different replicas and verifies
the reconstructed file before publishing it. Files with the same name but
different contents have distinct backup IDs. Rerunning an upload to the
same servers and with the same chunk size resumes the same backup.

## Network architecture

```text
                 OS-Ken controller
                    (OpenFlow)
                 ┌─────┴─────┐
      h1 ─────── s1          │
      Client    /  \         │
               s2   s3       │
                \  /         │
                 s4 ─────────┘
                /  \
              h2    h3
              Backup servers
```

| Node | Role | IP |
|---|---|---|
| h1 | Client | 10.0.0.1 |
| h2 | Backup replica 1 | 10.0.0.2 |
| h3 | Backup replica 2 | 10.0.0.3 |
| s1–s4 | OpenFlow switches | — |

The initial shortest path is s1 → s2 → s4. If the s1–s2 link fails,
s1 → s3 → s4 is selected. OpenFlow port-status events trigger replacement
of destination-MAC forwarding rules. Explicit drops prevent forwarding
on unreachable routes, and static ARP prevents broadcast loops.

The controller targets this fixed four-switch topology; MAC addresses and
switch ports are defined in `network/routing.py`. It selects by hop count,
not measured link utilization or latency.

## Project structure

```text
client/client.py       Upload/resume, restore and metrics CLI
servers/server.py      TCP server and durable, verified chunk storage
protocol.py           Shared framing, manifest and SHA-256 helpers
network/routing.py    Topology constants and shortest-path computation
network/controller.py OpenFlow port monitoring and forwarding
network/topology.py   Mininet topology and automated link-failure demo
tests/test_backup.py  Integration and routing tests
```

## 1. Run locally (no Mininet required)

Python 3.10+ is sufficient for the application and tests. From the
repository root, start the following in separate terminals:

```bash
python3 -m servers.server --host 127.0.0.1 --port 5001 --storage-dir local-backup-1
```

```bash
python3 -m servers.server --host 127.0.0.1 --port 5002 --storage-dir local-backup-2
```

Generate a test file and upload it:

```bash
mkdir -p test-files
python3 -c "import os; open('test-files/sample.bin','wb').write(os.urandom(1024*1024))"
python3 -m client.client upload test-files/sample.bin \
  --server 127.0.0.1:5001 --server 127.0.0.1:5002 \
  --metrics metrics/local-upload.json
```

The report prints a `backup_id`. Restore and compare the output:

```bash
python3 -m client.client restore BACKUP_ID \
  --server 127.0.0.1:5001 --server 127.0.0.1:5002 \
  --output restored-files/sample.bin
cmp test-files/sample.bin restored-files/sample.bin
```

Replace `BACKUP_ID` with the actual ID from the upload report.
Stop/restart a server and rerun the identical upload command to resume.
A backup exits with status 1 if any requested replica is incomplete,
even when another replica completed; rerunning repairs missing replicas.

To simulate a one-time TCP interruption, start a server using the additional
option `--interrupt-after 3` in a fresh storage directory. It disconnects
after storing the third chunk but before acknowledging it. The client
reconnects, checks the stored chunks, and skips the already committed ones.

## 2. Run in Mininet (Ubuntu)

Install Mininet and Open vSwitch according to the Ubuntu setup used
for your lab, then install OS-Ken:

```bash
python3 -m pip install -r requirements.txt
osken-manager --ofp-tcp-listen-port 6653 network/controller.py
```

In another terminal, from the project root:

```bash
sudo python3 network/topology.py
```

Use the Mininet CLI:

```text
mininet> pingall
mininet> h2 python3 -m servers.server --storage-dir backup-data-server1 > /tmp/backup1.log 2>&1 &
mininet> h3 python3 -m servers.server --storage-dir backup-data-server2 > /tmp/backup2.log 2>&1 &
mininet> h1 python3 -m client.client upload test-files/sample.bin --metrics metrics/mininet.json
mininet> link s1 s2 down
mininet> pingall
mininet> link s1 s2 up
```

Both backup nodes listen on TCP port 5001. Explicit storage directories
are essential because Mininet hosts share the underlying filesystem.

### Automated active path failure

Leave the controller running. Exit the interactive Mininet topology, then
run the automated demo with a file of at least 1 MiB:

```bash
sudo python3 network/topology.py --demo test-files/sample.bin \
  --fail-after 0.5 --bandwidth 10 --metrics metrics/failover.json
```

The demo starts two independent backup nodes in fresh directories,
waits for the first stored chunk, waits the specified interval, disconnects
s1–s2 while the upload is active, and probes h2 for connectivity.
The controller routes via s3; the upload finishes through the alternative
path or retries if TCP is interrupted. The demo restores the link and
terminates background processes. The report identifies the backup
storage directory so the data can be inspected afterwards.

If the upload finishes before link failure, choose a larger test file
or a shorter failure delay.

## Measurements

The optional client metrics report includes:

- Per-replica `payload_mbps`: attempted chunk payload bytes × 8 / elapsed
  replica-transfer seconds / 1,000,000. Attempts may include bytes not
  delivered by an interrupted TCP connection; this is not wire-level throughput.
- `aggregate_payload_mbps`: attempted payload across all replicas / total
  transfer interval, in decimal Mbps. Replicas are uploaded sequentially.
- `initial_verified_chunks`, `sent_chunks`, `attempts`, `failures` and
  `completed_replicas`: demonstrate resumption and distinguish full replication
  from a degraded result.
- `recovery_times_seconds`: elapsed time from detection of a TCP/application
  failure to the next successful chunk acknowledgement or final verification.
  Initial socket timeout before detection is not included; a transparent SDN
  failover may produce no TCP errors and an empty recovery array.
- Mininet demo `connectivity_recovery_seconds`: wall-clock time from
  initiating link-down to the first successful h1→h2 ping. This includes
  the probe duration and is an upper bound on recovery, not the exact
  instant a switch installed its flow. Null means no successful probe.

Compare normal and failure runs using fresh storage and the same file,
bandwidth, and chunk size. The optional demo delay intentionally reduces
throughput so the link can be disconnected mid-transfer.

## Tests and limitations

Run:

```bash
python3 -m unittest discover -s tests -v
```

The tests use actual TCP connections on localhost with temporary, isolated
storage. They cover replication, partial requests, bad checksums, lost
acknowledgements, restart/resume, corrupt replicas, empty files, unavailable
nodes, restoration and path computation. Full OpenFlow/Mininet execution
requires Ubuntu with the controller, OVS and appropriate privileges.

This is an educational, trusted-network prototype: it does not implement
authentication, TLS, access control or protection against malicious storage
nodes. Do not expose the TCP service to the public Internet. The changed
protocol/storage layout is not compatible with the original unversioned
chunk files. The backup ID should be kept with any retained backup.
