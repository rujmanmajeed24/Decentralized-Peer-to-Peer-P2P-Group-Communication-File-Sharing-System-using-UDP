# Decentralized-Peer-to-Peer-P2P-Group-Communication-File-Sharing-System-using-UDP
This project focuses on designing and developing a **decentralized, UDP-based Peer-to-Peer (P2P) communication and file-sharing application**. Unlike traditional client-server architectures, where all communication and data transfer depend on a central server, this system allows every participant (peer) to act as both a client and a server.

The application supports real-time group communication and distributed file sharing without relying on a central server or centralized storage. It uses UDP for communication and implements custom application-layer reliability mechanisms to ensure reliable message delivery and file transfer.

## Project Objectives

- Develop a decentralized communication system using UDP.
- Enable automatic peer discovery and group membership management.
- Implement reliable group chat with ordered and duplicate-free message delivery.
- Distribute file storage across multiple peers without storing complete files on a single peer.
- Support parallel downloads from multiple peers.
- Ensure fault tolerance when peers disconnect or crash during communication or file transfers.

## Key Features

### 1. Peer Discovery & Membership
- Discover peers over a LAN using broadcast/multicast or a bootstrap mechanism.
- Maintain an updated list of active peers.
- Detect peer joins, leaves, and unexpected disconnections using heartbeat messages.

### 2. Real-Time Group Chat
- Allow any peer to broadcast messages to the entire group.
- Ensure messages from the same sender are delivered in order.
- Implement acknowledgments and retransmissions to handle packet loss.
- Prevent duplicate message delivery.

### 3. Reliable UDP Communication
- Implement TCP-like reliability mechanisms at the application layer.
- Use sequence numbers, acknowledgments (ACKs), and retransmissions.
- Handle packet loss and duplicate packets.
- Support multiple simultaneous communication streams.
- Congestion control is not required.

### 4. Distributed File Storage
- Support at least two shared files of 2 MB or larger.
- Divide files into fixed-size chunks.
- Distribute chunks across different peers.
- Maintain at least two replicas of every chunk.
- Ensure that no single peer stores an entire shared file.

### 5. File Availability for New Peers
- Provide newly joined peers with the shared file metadata.
- Share chunk-location information across the network.
- Allow new peers to participate in distributed storage by taking over their assigned share of chunks.

### 6. Multi-Source File Download
- Download different file chunks from multiple peers simultaneously.
- Reconstruct the complete file after receiving all required chunks.
- Verify file integrity to ensure successful reconstruction.

### 7. Fault Tolerance
- Detect peer failures during file downloads.
- Switch to another available replica when a chunk source becomes unavailable.
- Continue downloads without restarting the entire process.
- Preserve file availability through replicated chunk storage.

## Protocol Design

Before implementation, an application-layer communication protocol is designed to define how peers exchange information.

The protocol specification includes:

- Message types such as `JOIN`, `LEAVE`, `HEARTBEAT`, `CHAT`, `ACK`, `CHUNK_REQUEST`, and `CHUNK_DATA`.
- Header structure and field sizes.
- Byte ordering and protocol versioning.
- Sequence numbers and acknowledgment mechanisms.
- Message exchange sequences for different operations.

All peers follow the same protocol specification to ensure interoperability.

## Technologies & Concepts

- **Programming Language:** C
- **Communication Protocol:** UDP
- **Networking:** Socket Programming
- **Concurrency:** POSIX Threads (Pthreads)
- **Data Structures:** Arrays, Linked Lists, Hash Tables / Peer Tables
- **Reliability:** Sequence Numbers, ACKs, Retransmission, Timeout Handling
- **Core Concepts:** Peer-to-Peer Networking, Distributed Systems, Multi-Source File Transfer, Fault Tolerance

## System Architecture

The application follows a fully decentralized architecture.

Each peer performs multiple responsibilities:

- Discovers and maintains connections with other peers.
- Sends and receives group chat messages.
- Stores assigned file chunks.
- Responds to chunk requests from other peers.
- Downloads chunks from multiple sources.
- Maintains information about available peers and shared files.

There is no permanent central server or centralized file storage.

## General Workflow

1. A peer starts the application.
2. It discovers existing peers through the discovery mechanism.
3. The peer joins the group and obtains membership and file metadata.
4. Shared files are divided into chunks and distributed across participating peers.
5. Peers exchange chat messages using reliable UDP communication.
6. When a peer requests a file, it obtains the chunk-location information.
7. Different chunks are downloaded from multiple peers in parallel.
8. Received chunks are reconstructed into the original file.
9. If a peer becomes unavailable, another replica is selected to complete the download.

## Performance Evaluation

The system is evaluated through practical experiments to measure:

- Message delivery reliability.
- Chat message ordering and duplicate prevention.
- File transfer time.
- Throughput and transfer efficiency.
- Performance with multiple participating peers.
- Recovery time after peer failure.
- Successful file reconstruction and integrity.

Measured results are documented through tables, calculations, and graphs in the project report.

## Running the Project

### Prerequisites

- GCC Compiler
- Linux environment or Windows with a suitable POSIX-compatible environment (e.g., WSL)
- POSIX Threads support
- Basic knowledge of networking and UDP socket programming

### Compilation

Compilation commands will depend on the project's source files. A typical GCC command is:

```bash
gcc *.c -o p2p_app -pthread
```

### Execution

Run the application on each participating peer:

```bash
./p2p_app
```

Make sure all peers are connected to the same network and that UDP communication is permitted through their firewalls.

> Note: Detailed compilation and execution instructions will be updated according to the final implementation.

## Demonstration & Testing

The project is tested with at least four simultaneously active peers.

The demonstration includes:

- Peer discovery and group formation.
- Real-time group messaging.
- Distributed file storage and chunk replication.
- Parallel multi-source file downloads.
- Terminating a peer during an active file download.
- Verifying that the download continues using another available replica.

##  Contributors

This project is developed collaboratively as part of an academic applied project, combining concepts from Computer Networks, Programming, and Data Structures.

**Course:** Computer Networks  
**Project Type:** Applied Group Project
