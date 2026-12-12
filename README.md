# Decentralized P2P Group Communication and File Sharing System using UDP

A decentralized, UDP-based peer-to-peer application for real-time group chat and distributed file sharing. There is **no central server and no central storage**: every peer is both client and server. Because UDP gives no delivery guarantees, the reliability that TCP normally provides (sequence numbers, acknowledgements, retransmission, ordering, duplicate removal and integrity checks) is implemented in the application layer. Congestion control is not implemented, as allowed by the project statement.

## Features

- **Peer discovery and membership**: LAN broadcast `DISCOVER` plus `PEER_LIST` exchange; every peer can answer, so no bootstrap peer is needed after joining. Joins, leaves and crashes are detected with heartbeats.
- **Reliable group chat**: full mesh delivery with a sequence number per sender and receiver, ACKs and retransmission. Messages from one sender arrive in order and without duplicates, even with packet loss.
- **Reliable data transfer over UDP**: selective repeat for file fragments, CRC32 integrity checks per chunk and per file, QUIC-like independent "streams" so file data never blocks chat.
- **Distributed file storage**: files are split into 16 KB chunks; each chunk is stored on 2 peers chosen by rendezvous hashing (no master node). No single peer holds a complete file.
- **File availability at joining**: a new peer receives the file list and chunk locations (`FILE_INFO`, `HAVE`) and takes over its share of the chunks.
- **Multi-source download**: chunks are fetched in parallel from several peers (first chunk random, then rarest first, end-game mode for the last chunks); the whole file is verified with CRC32.
- **Fault tolerance and re-replication**: if a source leaves or crashes during a download, the transfer switches to another replica; lost chunk copies are re-created on the remaining peers.

## Requirements

- Linux, or Windows with WSL (Ubuntu)
- `g++` with C++17 support and `make`

```bash
sudo apt install g++ make
```

The program uses only the C++ standard library and POSIX sockets.

## Build

```bash
make
```

This builds the executable `p2p`.

## Run

```bash
./p2p <port 5001-5050> <name> [discovery address]
```

**Four peers on one computer** (open four terminals):

```bash
./p2p 5001 Ali  127.0.0.1
./p2p 5002 Sara 127.0.0.1
./p2p 5003 Zoya 127.0.0.1
./p2p 5004 Hina 127.0.0.1
```

**Several computers on one LAN** (broadcast discovery, run on each computer):

```bash
./p2p 5001 Ali
```

Any line that does not start with `/` is sent to the whole group as a chat message.

## Commands

| Command | Meaning |
|---|---|
| `/peers` | List the active peers |
| `/share <path>` | Share a file with the group |
| `/files` | List the shared files |
| `/download <name>` | Download a file from several peers |
| `/store` | Show which chunks each peer must store and how many copies exist |
| `/stats` | Counters: chunks, fragments, repeated requests, checksum failures |
| `/loss <percent>` | Drop that share of incoming packets (for testing) |
| `/quit` | Leave the group |

Downloaded files are saved in `dl_<port>/<name>`.

## Demonstration: peer killed during a download

1. Create a test file and start the four peers:
   ```bash
   head -c 10485760 /dev/urandom > test10mb.bin
   ```
2. In Ali: `/share test10mb.bin`. Wait until `/store` shows "0 chunks below 2".
3. In Zoya: `/loss 30`, then `/download test10mb.bin`.
4. In another terminal, kill one source peer (no LEAVE is sent):
   ```bash
   kill -9 $(pgrep -f "^./p2p 5004")
   ```
5. Zoya prints "Download complete ... checksum OK" and where each chunk came from.
6. Check the result:
   ```bash
   cmp dl_5003/test10mb.bin test10mb.bin && echo IDENTICAL
   ```

## Protocol summary

All peers speak one application-layer protocol over UDP. Every packet starts with a fixed **32-byte header** (big-endian), followed by a payload of at most 1168 bytes:

| Offset | Field | Size (bytes) | Meaning |
|---|---|---|---|
| 0 | magic | 2 | `0x5047` ("PG") |
| 2 | version | 1 | Protocol version, currently 1 |
| 3 | type | 1 | Message type |
| 4 | flags | 2 | Reserved, sent as 0 |
| 6 | header_length | 2 | Always 32 |
| 8 | sender_id | 8 | Random 64-bit peer ID |
| 16 | session_id | 4 | Random number of this run |
| 20 | sequence_no | 4 | CHAT sequence number |
| 24 | ack_no | 4 | Sequence number acknowledged by an ACK |
| 28 | payload_length | 4 | Bytes after the header |

Message types: `JOIN` (1), `JOIN_ACK` (2), `LEAVE` (3), `HEARTBEAT` (4), `PEER_LIST` (5), `CHAT` (6), `ACK` (7), `FILE_INFO` (8), `HAVE` (10), `DISCOVER` (11), `CHUNK_REQUEST` (20), `CHUNK_DATA` (21), `CHUNK_ACK` (22), `CHUNK_NACK` (23).

The full specification (payload formats, message sequences, timers) is in the project report, Section 2.

## Source files

| File | Content |
|---|---|
| `app.cpp` | Program entry: creates the Node, Chat and Files objects and starts the loop |
| `protocol.cpp/.h` | Header encoding and decoding (big-endian), header checks |
| `network.cpp/.h` | UDP socket creation, sendto and recvfrom |
| `node.cpp/.h` | Discovery, JOIN / JOIN_ACK, PEER_LIST, HEARTBEAT, LEAVE, crash detection, packet dispatch |
| `chat.cpp/.h` | Reliable, ordered group chat |
| `files.cpp/.h` | `/share`, `/files`, `/store`, `/stats`; FILE_INFO and HAVE |
| `storage.cpp` | Chunk placement (rendezvous hashing), replication, deleting extra copies |
| `transfer.cpp` | Reliable transfer of one chunk over UDP, source selection, failover |
| `download.cpp` | Multi-source download, rarest first, end-game, whole-file check |
| `fileutil.cpp/.h` | CRC32, FNV-1a hash, helpers |
| `reliability.cpp/.h`, `main.cpp` | First two-peer reliability prototype; `sendACK` is still used by the chat. `main.cpp` is not part of the final build. |

## Design notes

- Single-threaded: one event loop waits with `poll()` on the UDP socket and the keyboard (50 ms timeout), so no locks are needed.
- Packets never exceed 1200 bytes, so there is no IP fragmentation. A 16 KB chunk travels as 17 fragments of up to 1000 bytes.
- Replica placement: every peer computes the same two holders of each chunk from the member list, without exchanging any message.

## Limitations

- Fixed timeouts (not adaptive), so very lossy networks are slow.
- Full-mesh membership and port scanning make it suitable for small groups (tested with 4 peers).
- No encryption or authentication.
- No chat history for late joiners and no global order between different senders.

## Contributors

| Name | Student ID | Role |
|---|---|---|
| Anousha Rashid   | 500798 | Network Core |
| Mariam Mukhtiar  | 533881 | Chat and Members |
| Rujman Majeed    | 508713 | File Management |


**Course:** EC-330 Computer Networks, Fall 2026
**Submitted to:** Dr. Muhammad Umar Farooq, Engr. Ayesha Khanam
