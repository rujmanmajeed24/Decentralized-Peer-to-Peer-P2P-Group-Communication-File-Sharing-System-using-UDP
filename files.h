#ifndef FILES_H
#define FILES_H

// Files: Member C's module (file sharing).
//
// The module is split into files by job:
//   files.cpp     /share, FILE_INFO and HAVE messages, commands, timer
//   storage.cpp   FUNCTION 4: which peer stores which chunk, replication
//   transfer.cpp  FUNCTION 3: reliable chunk transfer over UDP
//   download.cpp  FUNCTION 5: multi-source download, fault tolerance
//   fileutil.cpp  CRC32 and other small helpers
//
// All of them implement the class Files declared below.

#include "node.h"

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

// Message types for the file module (8, 9, 10 and 20+ are free in node.h)
const uint8_t MSG_FILE_INFO     = 8;    // "this file exists"
const uint8_t MSG_HAVE          = 10;   // "these chunks are on my disk"
const uint8_t MSG_CHUNK_REQUEST = 20;   // "send me these pieces of chunk N"
const uint8_t MSG_CHUNK_DATA    = 21;   // one piece of a chunk
const uint8_t MSG_CHUNK_ACK     = 22;   // "chunk N arrived and is correct"
const uint8_t MSG_CHUNK_NACK    = 23;   // "I do not have chunk N"

// Every chunk must be stored on this many different peers
const size_t REPLICAS = 2;

// Every chunk is 16 KB, so a 2 MB file has 128 chunks.
const uint32_t CHUNK_SIZE = 16 * 1024;

// A chunk travels in pieces ("fragments") of at most this many bytes,
// so that one UDP packet stays smaller than MAX_PAYLOAD.
const size_t FRAGMENT_SIZE = 1000;

// ---------- settings (times, limits) ----------
const auto ANNOUNCE_EVERY  = std::chrono::seconds(5);       // FILE_INFO, HAVE
const auto HAVE_MIN_GAP    = std::chrono::milliseconds(500);
const auto SYNC_EVERY      = std::chrono::milliseconds(200);
const auto RETRY_AFTER     = std::chrono::milliseconds(200); // ask again after
const int  MAX_ATTEMPTS    = 6;     // requests without any progress, then
                                    // the transfer moves to another peer
const size_t MAX_IN_FLIGHT = 12;    // chunks fetched for replication at once
const size_t MAX_PER_SOURCE = 3;    // ... from one peer
const size_t MAX_DL_IN_FLIGHT  = 12;  // chunks fetched for /download at once
const size_t MAX_DL_PER_SOURCE = 4;
const int  SUSPECT_AFTER   = 3;     // silent requests before we avoid a peer
const auto SUSPECT_FOR     = std::chrono::seconds(5);

// Everything we know about one shared file
struct FileInfo
{
    uint64_t file_id;                  // unique number for this file
    uint64_t owner_id;                 // peer that first shared the file
    uint32_t chunk_size;               // bytes per chunk
    std::string name;                  // file name only, no folders
    std::string path;                  // original file on my disk. Empty if
                                       // it is not mine or if the group no
                                       // longer needs it.
    uint64_t size;                     // total bytes
    uint32_t num_chunks;               // size / chunk_size, rounded up
    uint32_t file_crc;                 // checksum of the whole file
    std::vector<uint32_t> chunk_crc;   // checksum of each chunk (owner only)
    std::vector<bool> stored;          // which chunks are in my store folder
    bool reported = true;              // printed "my share is complete"?
};

// A chunk that is being downloaded right now
struct Transfer
{
    uint64_t file_id;
    uint32_t chunk;
    uint64_t source;                   // peer we asked
    uint32_t length;                   // bytes in this chunk
    uint32_t frag_total;               // number of fragments
    std::vector<bool> got;             // which fragments arrived
    uint32_t got_count;
    std::string data;                  // the chunk, filled piece by piece
    uint32_t crc;                      // checksum sent by the source
    bool have_crc;
    int attempts;                      // requests without any progress
    Clock::time_point last_progress;
    uint64_t backup_source = 0;        // second peer asked in "end-game" mode
    bool download = false;             // started by /download (not replication)
};

// A /download that is running
struct Download
{
    uint64_t file_id;
    Clock::time_point started;
    std::set<uint32_t> parts;          // chunks saved as .part files
    std::map<std::string, uint32_t> from;   // chunks received per peer name
    bool picked_first = false;         // first chunk is random, then rarest
    bool endgame = false;              // asking two peers for the last chunks
    uint32_t next_percent = 25;        // next progress line to print
};

// Numbers for the report (shown by /stats)
struct FileStats
{
    uint64_t chunks_received = 0;
    uint64_t bytes_received = 0;
    uint64_t frags_received = 0;
    uint64_t frags_duplicate = 0;
    uint64_t requests_sent = 0;
    uint64_t retransmit_requests = 0;
    uint64_t crc_failures = 0;
    uint64_t frags_sent = 0;
    uint64_t chunks_served = 0;
};

class Files
{
public:
    explicit Files(Node& node);

private:
    typedef std::pair<uint64_t, uint32_t> ChunkKey;   // (file_id, chunk)

    Node& node;
    std::string store_dir;                 // folder with the chunks I store
    std::string dl_dir;                    // finished downloads, and .part files
    std::map<uint64_t, FileInfo> files;    // file_id -> info
    Clock::time_point next_announce;       // when to repeat FILE_INFO
    Clock::time_point next_have;           // when to repeat HAVE
    Clock::time_point next_have_fast;      // HAVE after a change, not too often
    Clock::time_point next_sync;           // when to look for missing chunks
    bool have_dirty = false;               // my chunks changed, tell the others
    FileStats stats;
    std::map<uint64_t, Download> downloads;               // file_id -> download
    std::map<uint64_t, Clock::time_point> suspect;        // silent peers

    // what the other peers have: peer -> file -> chunk bits
    std::map<uint64_t, std::map<uint64_t, std::vector<bool>>> peer_have;
    std::map<ChunkKey, Transfer> transfers;

    // ===== files.cpp =====
    void share(const std::string& path);   // /share <path>
    void listFiles() const;                // /files
    void showStore() const;                // /store
    void showStats() const;                // /stats

    // FILE_INFO and HAVE (files.cpp)
    std::string encodeInfo(const FileInfo& info) const;
    void sendInfo(uint64_t peer_id, const FileInfo& info);
    void sendHave(uint64_t peer_id, const FileInfo& info);
    void announceTo(uint64_t peer_id);     // FILE_INFO + HAVE for every file
    void onFileInfo(const Peer& from, const PacketHeader& header,
                    const std::string& payload);
    void onHave(const Peer& from, const PacketHeader& header,
                const std::string& payload);

    void onTick();                                // every 50 ms

    // ===== storage.cpp (Function 4) =====
    // who stores which chunk
    std::vector<uint64_t> members() const;     // me + all active peers
    std::vector<uint64_t> holdersAmong(const std::vector<uint64_t>& ids,
                                       uint64_t file_id, uint32_t chunk) const;
    std::vector<uint64_t> holdersOf(uint64_t file_id, uint32_t chunk) const;

    // chunks on disk
    std::string chunkPath(const FileInfo& f, uint32_t chunk) const;
    uint32_t chunkLength(const FileInfo& f, uint32_t chunk) const;
    bool readChunk(const FileInfo& f, uint32_t chunk, std::string& out) const;
    void saveChunk(FileInfo& f, uint32_t chunk, const std::string& data);
    void dropChunk(FileInfo& f, uint32_t chunk);
    bool peerHas(uint64_t peer_id, uint64_t file_id, uint32_t chunk) const;

    void sync();                                  // start missing transfers
    void tryStart(FileInfo& f, uint32_t chunk);

    // ===== transfer.cpp (Function 3) =====
    void sendRequest(Transfer& t);
    void sendRequestTo(Transfer& t, uint64_t peer_id);
    bool dropSource(Transfer& t, uint64_t peer_id);   // true: erase transfer
    bool isSuspect(uint64_t peer_id) const;
    uint64_t pickSource(const FileInfo& f, uint32_t chunk, uint64_t exclude,
                        size_t cap) const;
    void beginTransfer(FileInfo& f, uint32_t chunk, uint64_t source,
                       bool download);

    void checkTransfers();                        // repeat missing fragments

    // ===== download.cpp (Function 5) =====
    std::string partPath(const FileInfo& f, uint32_t chunk) const;
    void download(const std::string& name);       // command: /download <name>
    void downloadStep();
    bool finishDownload(Download& d, FileInfo& f);
    void finishTransfer(const ChunkKey& key);
    void onChunkRequest(const Peer& from, const PacketHeader& header,
                        const std::string& payload);
    void onChunkData(const Peer& from, const PacketHeader& header,
                     const std::string& payload);
    void onChunkAck(const Peer& from, const PacketHeader& header,
                    const std::string& payload);
    void onChunkNack(const Peer& from, const PacketHeader& header,
                     const std::string& payload);
    void onLeave(const Peer& peer);
};

#endif