# Decentralized P2P Group Communication & File Sharing System using UDP

EC-330 Computer Networks, NUST (DE-46-CE, Fall 2026), applied group project.

A decentralized, UDP-based peer-to-peer application for **group chat** and **file sharing**.
There is **no central server and no central storage**: every peer is both client and server.
Because UDP gives no guarantees, the reliability that TCP normally provides (sequence numbers,
acknowledgements, retransmission, ordering, duplicate removal, checksums) is built in the
application layer.

## What the system does

| Requirement | How it is done | Source files |
|---|---|---|
| Peer discovery and membership | UDP broadcast `DISCOVER` on ports 5001 to 5050, `JOIN` / `JOIN_ACK`, `HEARTBEAT` every second, a peer is removed after 6 s of silence or on `LEAVE` | `node.cpp` |
| Group chat | Every message goes to every active peer with its own sequence number, ACK and 300 ms retransmission; ordered, no duplicates | `chat.cpp` |
| Reliable data transfer over UDP | 32-byte header, sequence and ACK numbers, big-endian | `protocol.cpp`, `network.cpp`, `reliability.cpp` |
| Distributed file storage | Files are cut into 16 KB chunks; every chunk is stored on 2 peers; no peer keeps a whole file | `storage.cpp`, `files.cpp` |
| File availability at joining | A new peer receives the file list (`FILE_INFO`) and chunk locations (`HAVE`) and fetches its own share | `files.cpp`, `storage.cpp` |
| Multi-source download | Chunks are fetched from several peers at the same time, rarest chunk first, end-game mode, checksum of the whole file | `download.cpp` |
| Fault tolerance | If a source dies during a download, its chunks are requested from another replica; lost chunks are re-replicated | `transfer.cpp`, `download.cpp`, `storage.cpp` |

## Requirements

- Linux, or Windows with **WSL (Ubuntu)**
- `g++` with C++17 and `make` (`sudo apt install g++ make`)

## Build

```bash
make          # builds the program "p2p"
make clean    # removes p2p and the .o files
```

`main.cpp` is **not** part of the build. It is the early two-peer reliability test program.
The real application starts in `app.cpp`.

## Run

```
./p2p <port 5001-5050> <name> [discovery address]
```

**One computer, several terminals** (use `127.0.0.1` and a different port and name in each terminal):

```bash
./p2p 5001 Ali   127.0.0.1
./p2p 5002 Sara  127.0.0.1
./p2p 5003 Zoya  127.0.0.1
./p2p 5004 Hina  127.0.0.1
```

**Several computers on one network** (broadcast is used for discovery, UDP must be allowed by the firewall):

```bash
./p2p 5001 Ali
```

Any line that does not start with `/` is sent as a chat message to the whole group.

## Commands

| Command | Meaning |
|---|---|
| `/peers` | list the active peers |
| `/share <path>` | share a file with the group |
| `/files` | list the files the group shares |
| `/download <name>` | download a file from several peers |
| `/store` | which chunks each peer must store, and what is on my disk |
| `/stats` | counters: chunks, fragments, repeated requests, checksum failures |
| `/loss <percent>` | drop that percent of incoming packets (to test reliability) |
| `/quit` | leave the group |

## Demo (4 peers, a peer is killed during a download)

1. Create a test file: `head -c 10485760 /dev/urandom > test10mb.bin`
2. Start the 4 peers as shown above.
3. In Ali: `/share test10mb.bin`
4. Wait about 45 seconds, then check with `/store` that it says
   `at least 2 per chunk (0 chunks below 2)`.
5. In Zoya: `/loss 30` and then `/download test10mb.bin`
6. In **another terminal** kill one source: `kill -9 $(pgrep -f "^./p2p 5004")`
7. Zoya prints `Download complete ... checksum OK` and where each chunk came from.
8. Check: `cmp dl_5003/test10mb.bin test10mb.bin && echo IDENTICAL`

## Protocol

All numbers are **big-endian**. Every packet starts with this 32-byte header:

| Field | Size | Meaning |
|---|---|---|
| magic | 2 | `0x5047` |
| version | 1 | `1` |
| type | 1 | message type |
| flags | 2 | unused |
| header_length | 2 | `32` |
| sender_id | 8 | random ID of the sender |
| session_id | 4 | random number of this run |
| sequence_no | 4 | sequence number (chat) |
| ack_no | 4 | acknowledged number |
| payload_length | 4 | bytes after the header (at most 1168) |

| Type | Name | Used for |
|---|---|---|
| 1 | JOIN | "I want to join" (carries the name) |
| 2 | JOIN_ACK | answer to JOIN |
| 3 | LEAVE | leaving the group |
| 4 | HEARTBEAT | "I am alive" |
| 5 | PEER_LIST | list of known peers |
| 6 | CHAT | a chat message |
| 7 | ACK | acknowledgement of a chat message |
| 8 | FILE_INFO | a shared file: id, owner, size, CRC32, chunk count, name |
| 10 | HAVE | bit field of the chunks a peer stores |
| 11 | DISCOVER | "who is there?" |
| 20 | CHUNK_REQUEST | ask for missing fragments of a chunk |
| 21 | CHUNK_DATA | one fragment (at most 1000 bytes) of a chunk, with the chunk CRC32 |
| 22 | CHUNK_ACK | chunk received and checked |
| 23 | CHUNK_NACK | "I do not have this chunk" |

Payload layouts of the file messages are written at the top of `files.cpp` and `transfer.cpp`.

## How file sharing works

1. **Chunking.** `/share` cuts the file into 16 KB chunks and computes a CRC32 for the file.
2. **Announcement.** `FILE_INFO` tells every peer that the file exists. It is repeated every 5 s,
   so lost packets and late joiners are covered.
3. **Placement without a master.** For every chunk each peer gets a score
   `hash(file_id, chunk, peer_id)`. The 2 peers with the highest scores must store it
   (rendezvous hashing). All peers compute the same result, and when a peer joins or leaves
   only its own chunks move.
4. **Replication.** Each peer fetches the chunks it must store (`CHUNK_REQUEST`) and keeps them in
   `store_<port>/`. When every owner has a chunk, extra copies are deleted. When all chunks are
   safe, the original owner stops serving its original file.
5. **Reliable chunk transfer.** A chunk is sent as fragments of at most 1000 bytes. The receiver
   remembers which fragments arrived and, after 200 ms of silence, asks again only for the
   missing ones (selective repeat). The finished chunk is checked with CRC32.
6. **Download.** Chunks that are already on my disk are used directly. The others are fetched from
   several peers at once: the first chunk is random, after that the rarest chunk first.
   For the last chunks a second peer is asked too (end-game). At the end the pieces are joined
   in `dl_<port>/` and the CRC32 of the whole file is checked.
7. **Failure.** A peer that stays silent is avoided and its transfers move to another peer that
   has the chunk. When a peer leaves or crashes, the others fetch its chunks so that every chunk
   is on 2 peers again.

Settings (chunk size, number of copies, timeouts) are at the top of `files.h`.

## Source files

| File | Content |
|---|---|
| `app.cpp` | starts the node, the chat and the file module |
| `node.cpp/.h` | discovery, membership, heartbeat, packet dispatch |
| `chat.cpp/.h` | group chat |
| `protocol.cpp/.h`, `network.cpp/.h`, `reliability.cpp/.h` | header coding, UDP socket, ACK helpers |
| `files.cpp/.h` | `/share`, `FILE_INFO`, `HAVE`, commands, timer |
| `storage.cpp` | which peer stores which chunk, replication |
| `transfer.cpp` | reliable transfer of one chunk over UDP |
| `download.cpp` | multi-source download, rarest first, end-game |
| `fileutil.cpp/.h` | CRC32 and small helpers |

Folders created while the program runs (not in the repository):
`store_<port>/` holds the chunks of that peer, `dl_<port>/` holds the files it downloaded.

## Troubleshooting

| Problem | Solution |
|---|---|
| `Bind failed!` | that port is already used; choose another port from 5001 to 5050 or run `pkill -9 -x p2p` |
| `make: command not found` | `sudo apt install make g++` |
| peers do not see each other on one computer | give every peer the address `127.0.0.1` as the third argument |
| a command is sent as chat text | commands must start with `/` |

## Limitations

- The group is meant for small networks (tested with 4 peers). Discovery scans 50 ports.
- With only 1 or 2 peers left, the copies of a chunk cannot be 2 on separate peers any more.
- Files are not encrypted.

## Team

| Role | Name | Student ID |
|---|---|---|
| Member A (Network Core)| Anousha Rashid | 500798 |
| Member B (Chat and members)| Mariam Mukhtiar | 533881 |
| Member C (Files) | Rujman Majeed | 508713 |

Course: EC-330 Computer Networks. Supervisors: Dr. Muhammad Umar Farooq, Engr. Ayesha Khanam.
