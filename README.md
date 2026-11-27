# Distributed Backup System

A Python-based distributed file backup system designed using Mininet, OpenFlow and SDN (Software Defined Networking).

The system is designed to distribute file chunks across multiple backup servers, verify data integrity using SHA-256 checksums, and use alternate network paths when network links fail.

## Project Overview

The Distributed Backup System explores how distributed storage and Software Defined Networking can be combined to improve file backup reliability.

A client divides files into smaller chunks and sends them to multiple backup servers. Each chunk is verified using SHA-256 checksums to help detect data corruption.

The network uses a diamond-shaped topology managed by an OpenFlow controller.

## System Architecture

The project uses a four-switch diamond topology.

```text
                 Controller
                     |
                     |
                    s1
                   /  \
                  /    \
                 s2    s3
                  \    /
                   \  /
                    s4
                   /  \
                  h2    h3
```

**Network Nodes:**

| Node | Role | IP Address |
|---|---|---|
| h1 | Client | 10.0.0.1 |
| h2 | Backup Server 1 | 10.0.0.2 |
| h3 | Backup Server 2 | 10.0.0.3 |
| s1–s4 | OpenFlow Switches | — |

## Features and Design

- **File Chunking:** Files are divided into smaller chunks of 64 KB.
- **Distributed Backup:** File chunks are intended to be replicated across multiple backup servers.
- **Checksum Verification:** SHA-256 checksums are used to verify chunk integrity.
- **SDN-Based Networking:** An OpenFlow controller manages network forwarding.
- **Dynamic Path Selection:** The controller uses network topology information to find paths between switches.
- **Failure Simulation:** Network links can be disconnected and restored to study alternate path selection.
- **File Restoration:** Stored chunks are intended to be retrieved and reconstructed into the original file.

## Technologies Used

- Python
- Mininet
- Open vSwitch (OVS)
- OS-Ken SDN Controller
- OpenFlow 1.3
- TCP Socket Programming
- SHA-256

## Project Structure

```text
distributed-backup-system/
│
├── client/
│   └── client.py
│
├── servers/
│   └── server.py
│
├── network/
│   ├── controller.py
│   └── topology.py
│
├── test-files/
├── restored-files/
├── backup-data-server1/
├── backup-data-server2/
│
├── README.md
├── requirements.txt
└── .gitignore
```

## Installation

The network environment is designed for Ubuntu with Mininet and Open vSwitch installed.

Install the Python dependency:

```bash
pip install -r requirements.txt
```

Mininet and Open vSwitch must be installed separately.

## Running the Project

Start the SDN controller:

```bash
osken-manager network/controller.py
```

In another terminal, start the Mininet topology:

```bash
sudo python3 network/topology.py
```

The Mininet CLI can be used to inspect connectivity and simulate link failures.

Example:

```bash
pingall
```

Simulate a link failure:

```bash
link s1 s2 down
```

Restore the link:

```bash
link s1 s2 up
```

## Project Status

This repository currently contains a reconstructed implementation based on the original project design.

The original Ubuntu demonstration included successful file uploads to two backup servers, SHA-256 verification of stored chunks, file restoration and network path changes following link failure.

The GitHub code is being reconstructed separately and still requires end-to-end testing before it can be considered a verified replacement for the original implementation.

## Future Improvements

- Fully tested file restoration and reconstruction.
- Reliable recovery when a backup server becomes unavailable.
- Resume interrupted file transfers.
- Performance comparison across different network paths.
- Throughput and recovery-time measurements.

