#include "files.h"
#include "fileutil.h"

#include <algorithm>
#include <dirent.h>
#include <fstream>
#include <iomanip>
#include <sys/stat.h>
#include <unistd.h>

// files.cpp: the "front" of the file module.
//   - sets up the module and the commands (/share /files /store /stats
//     /download)
//   - /share: split a file into chunks
//   - FILE_INFO and HAVE messages: tell the group which files and chunks
//     exist
//   - the 50 ms timer
//
// The other parts of the module:
//   storage.cpp   which peer stores which chunk, replication
//   transfer.cpp  moving one chunk over UDP reliably
//   download.cpp  downloading a whole file from several peers

namespace
{
    // FILE_INFO payload before the name:
    // file_id(8) owner_id(8) size(8) file_crc(4) num_chunks(4)
    // chunk_size(4) name_length(1)
    const size_t INFO_FIXED = 37;
    const size_t MAX_NAME = 200;

    // Safety limits for numbers that come from the network
    const uint32_t MAX_CHUNKS = 1 << 20;
    const uint32_t MAX_CHUNK_SIZE = 200 * FRAGMENT_SIZE;
}

Files::Files(Node& n) : node(n)
{
    // The store folder is named after my port, so several peers on one
    // computer do not mix their chunks.
    sockaddr_in local;
    socklen_t length = sizeof(local);
    getsockname(node.socketFd(), (sockaddr*)&local, &length);
    store_dir = "store_" + std::to_string(ntohs(local.sin_port));
    mkdir(store_dir.c_str(), 0755);
    dl_dir = "dl_" + std::to_string(ntohs(local.sin_port));
    mkdir(dl_dir.c_str(), 0755);

    // Remove chunks left over from an earlier run
    if (DIR* dir = opendir(store_dir.c_str()))
    {
        while (dirent* entry = readdir(dir))
        {
            std::string name = entry->d_name;
            if (name.size() > 6 && name.substr(name.size() - 6) == ".chunk")
                unlink((store_dir + "/" + name).c_str());
        }
        closedir(dir);
    }
    if (DIR* dir = opendir(dl_dir.c_str()))
    {
        while (dirent* entry = readdir(dir))
        {
            std::string name = entry->d_name;
            if (name.size() > 5 && name.substr(name.size() - 5) == ".part")
                unlink((dl_dir + "/" + name).c_str());
        }
        closedir(dir);
    }

    node.onCommand("share", [this](const std::string& args)
    {
        share(trim(args));
    });
    node.onCommand("download", [this](const std::string& args)
    {
        download(trim(args));
    });
    node.onCommand("files", [this](const std::string&) { listFiles(); });
    node.onCommand("store", [this](const std::string&) { showStore(); });
    node.onCommand("stats", [this](const std::string&) { showStats(); });

    node.onPacket(MSG_FILE_INFO,
        [this](const Peer& p, const PacketHeader& h, const std::string& d)
        { onFileInfo(p, h, d); });
    node.onPacket(MSG_HAVE,
        [this](const Peer& p, const PacketHeader& h, const std::string& d)
        { onHave(p, h, d); });
    node.onPacket(MSG_CHUNK_REQUEST,
        [this](const Peer& p, const PacketHeader& h, const std::string& d)
        { onChunkRequest(p, h, d); });
    node.onPacket(MSG_CHUNK_DATA,
        [this](const Peer& p, const PacketHeader& h, const std::string& d)
        { onChunkData(p, h, d); });
    node.onPacket(MSG_CHUNK_ACK,
        [this](const Peer& p, const PacketHeader& h, const std::string& d)
        { onChunkAck(p, h, d); });
    node.onPacket(MSG_CHUNK_NACK,
        [this](const Peer& p, const PacketHeader& h, const std::string& d)
        { onChunkNack(p, h, d); });

    // A new peer gets the list of files and what I have straight away
    node.onJoin([this](const Peer& peer) { announceTo(peer.id); });
    node.onLeave([this](const Peer& peer, bool) { onLeave(peer); });
    node.onTick([this]() { onTick(); });

    Clock::time_point now = Clock::now();
    next_announce = next_have = now + ANNOUNCE_EVERY;
    next_have_fast = next_sync = now;
}

void Files::share(const std::string& path)
{
    if (path.empty())
    {
        std::cout << "Usage: /share <file path>" << std::endl;
        return;
    }

    std::ifstream in(path, std::ios::binary);
    if (!in)
    {
        std::cout << "Cannot open file: " << path << std::endl;
        return;
    }

    FileInfo info;
    info.name = baseName(path);
    info.path = path;
    info.size = 0;
    info.file_crc = 0;
    info.owner_id = node.id();
    info.chunk_size = CHUNK_SIZE;

    // Read one chunk at a time, so a big file never has to fit in memory
    std::vector<unsigned char> buffer(CHUNK_SIZE);
    while (in)
    {
        in.read((char*)buffer.data(), CHUNK_SIZE);
        std::streamsize got = in.gcount();
        if (got <= 0) break;

        info.chunk_crc.push_back(crcUpdate(0, buffer.data(), got));
        info.file_crc = crcUpdate(info.file_crc, buffer.data(), got);
        info.size += got;
    }

    if (info.size == 0)
    {
        std::cout << "File is empty, nothing to share." << std::endl;
        return;
    }

    info.num_chunks = (uint32_t)info.chunk_crc.size();
    info.stored.assign(info.num_chunks, false);

    // The ID depends on the name, size and owner, so two peers sharing
    // files with the same name do not collide.
    info.file_id = hashText(info.name + ":" + std::to_string(info.size) +
                            ":" + std::to_string(node.id()));

    if (files.count(info.file_id))
    {
        std::cout << info.name << " is already shared." << std::endl;
        return;
    }

    files[info.file_id] = info;
    FileInfo& f = files[info.file_id];

    std::cout << "Shared " << f.name << ": " << f.size << " bytes, "
              << f.num_chunks << " chunks of " << CHUNK_SIZE
              << " bytes, file CRC " << std::hex << std::setw(8)
              << std::setfill('0') << f.file_crc << std::dec
              << std::setfill(' ') << std::endl;

    // Step 4: I keep only the chunks that belong to me. The other peers
    // fetch their chunks from my original file (see sync()).
    std::vector<uint64_t> ids = members();
    for (uint32_t c = 0; c < f.num_chunks; c++)
    {
        if (!contains(holdersAmong(ids, f.file_id, c), node.id())) continue;
        std::string data;
        if (readChunk(f, c, data)) saveChunk(f, c, data);
    }

    for (const Peer& peer : node.activePeers())
    {
        sendInfo(peer.id, f);
        sendHave(peer.id, f);
    }
}

void Files::listFiles() const
{
    if (files.empty())
    {
        std::cout << "No shared files yet. Use /share <path>" << std::endl;
        return;
    }

    std::cout << "Files I know about: " << files.size() << std::endl;
    for (const auto& entry : files)
    {
        const FileInfo& f = entry.second;

        std::string owner = "offline";
        if (f.owner_id == node.id()) owner = "you";
        else if (const Peer* p = node.findPeer(f.owner_id)) owner = p->name;

        std::cout << "  " << f.name << "  " << f.size << " bytes  "
                  << f.num_chunks << " chunks  (shared by " << owner << ")"
                  << std::endl;
    }
}

std::string Files::encodeInfo(const FileInfo& info) const
{
    std::string name = info.name.substr(0, MAX_NAME);

    std::vector<unsigned char> data;
    put64(data, info.file_id);
    put64(data, info.owner_id);
    put64(data, info.size);
    put32(data, info.file_crc);
    put32(data, info.num_chunks);
    put32(data, info.chunk_size);
    data.push_back((unsigned char)name.size());

    std::string payload(data.begin(), data.end());
    return payload + name;
}

void Files::sendInfo(uint64_t peer_id, const FileInfo& info)
{
    node.sendToPeer(peer_id, MSG_FILE_INFO, encodeInfo(info));
}

// HAVE payload: file_id(8) + one bit per chunk (bit 0 of byte 0 = chunk 0).
// A peer that still owns the original file can serve every chunk.
void Files::sendHave(uint64_t peer_id, const FileInfo& f)
{
    bool original = !f.path.empty();
    size_t bytes = (f.num_chunks + 7) / 8;
    if (8 + bytes > MAX_PAYLOAD) return;        // file too big for one HAVE

    std::vector<unsigned char> data;
    put64(data, f.file_id);
    std::vector<unsigned char> bits(bytes, 0);
    for (uint32_t c = 0; c < f.num_chunks; c++)
    {
        if (original || f.stored[c]) bits[c / 8] |= (unsigned char)(1 << (c % 8));
    }
    data.insert(data.end(), bits.begin(), bits.end());

    node.sendToPeer(peer_id, MSG_HAVE, std::string(data.begin(), data.end()));
}

void Files::announceTo(uint64_t peer_id)
{
    for (const auto& entry : files)
    {
        sendInfo(peer_id, entry.second);
        sendHave(peer_id, entry.second);
    }
}

void Files::onFileInfo(const Peer&, const PacketHeader&,
                       const std::string& payload)
{
    if (payload.size() < INFO_FIXED) return;
    const unsigned char* d = (const unsigned char*)payload.data();

    FileInfo f;
    f.file_id    = get64(d);
    f.owner_id   = get64(d + 8);
    f.size       = get64(d + 16);
    f.file_crc   = get32(d + 24);
    f.num_chunks = get32(d + 28);
    f.chunk_size = get32(d + 32);
    size_t name_length = d[36];

    // Ignore broken or impossible messages
    if (payload.size() != INFO_FIXED + name_length) return;
    if (f.size == 0 || f.chunk_size == 0) return;
    if (f.chunk_size > MAX_CHUNK_SIZE || f.num_chunks > MAX_CHUNKS) return;
    if ((f.size + f.chunk_size - 1) / f.chunk_size != f.num_chunks) return;

    // Already known: the same message arrives again every few seconds
    if (files.count(f.file_id)) return;

    for (size_t i = 0; i < name_length; i++)
    {
        unsigned char c = d[INFO_FIXED + i];
        f.name += (c < 32 || c == 127 || c == '/' || c == '\\') ? '_' : (char)c;
    }
    if (f.name.empty()) f.name = "unnamed";

    f.stored.assign(f.num_chunks, false);
    f.reported = false;
    files[f.file_id] = f;
    std::cout << "* New file: " << f.name << " (" << f.size << " bytes, "
              << f.num_chunks << " chunks)" << std::endl;
}

void Files::onHave(const Peer& from, const PacketHeader&,
                   const std::string& payload)
{
    if (payload.size() < 8) return;
    const unsigned char* d = (const unsigned char*)payload.data();

    auto it = files.find(get64(d));
    if (it == files.end()) return;              // FILE_INFO has not arrived
    const FileInfo& f = it->second;
    if (payload.size() != 8 + (f.num_chunks + 7) / 8) return;

    std::vector<bool> bits(f.num_chunks, false);
    for (uint32_t c = 0; c < f.num_chunks; c++)
    {
        bits[c] = (d[8 + c / 8] >> (c % 8)) & 1;
    }
    peer_have[from.id][f.file_id] = bits;
}

void Files::onTick()
{
    Clock::time_point now = Clock::now();

    checkTransfers();
    downloadStep();

    if (now >= next_sync)
    {
        next_sync = now + SYNC_EVERY;
        sync();
    }

    // UDP can lose packets, so the file list and the chunk lists are
    // repeated every few seconds. HAVE is also sent soon after a change.
    bool periodic = now >= next_announce;
    bool changed = have_dirty && now >= next_have_fast;
    if (!periodic && !changed) return;

    if (periodic) next_announce = now + ANNOUNCE_EVERY;
    next_have_fast = now + HAVE_MIN_GAP;
    have_dirty = false;

    for (const Peer& peer : node.activePeers())
    {
        for (const auto& entry : files)
        {
            if (periodic) sendInfo(peer.id, entry.second);
            sendHave(peer.id, entry.second);
        }
    }
}

// /store: who must store what, and what is really on my disk
void Files::showStore() const
{
    if (files.empty())
    {
        std::cout << "No files yet." << std::endl;
        return;
    }

    std::vector<uint64_t> ids = members();

    for (const auto& entry : files)
    {
        const FileInfo& f = entry.second;

        std::map<uint64_t, uint32_t> count;     // chunks per peer
        std::vector<uint32_t> mine;             // chunks I must store
        uint32_t min_copies = 1000000, below = 0;
        for (uint32_t chunk = 0; chunk < f.num_chunks; chunk++)
        {
            for (uint64_t id : holdersAmong(ids, f.file_id, chunk))
            {
                count[id]++;
                if (id == node.id()) mine.push_back(chunk);
            }

            // copies that really exist (in stores, original file excluded)
            uint32_t copies = f.stored[chunk] ? 1 : 0;
            for (const Peer& p : node.activePeers())
            {
                auto pit = peer_have.find(p.id);
                if (pit == peer_have.end()) continue;
                auto fit = pit->second.find(f.file_id);
                if (fit != pit->second.end() && chunk < fit->second.size() &&
                    fit->second[chunk]) copies++;
            }
            min_copies = std::min(min_copies, copies);
            if (copies < REPLICAS) below++;
        }

        std::cout << f.name << ": " << f.num_chunks << " chunks, each on "
                  << std::min(REPLICAS, ids.size()) << " peers" << std::endl;

        for (uint64_t id : ids)
        {
            std::string name = "you";
            if (id != node.id())
            {
                const Peer* p = node.findPeer(id);
                name = p ? p->name : "?";
            }
            std::cout << "  " << name << ": must store " << count[id]
                      << " chunks (" << (100 * count[id] / f.num_chunks)
                      << "%)" << std::endl;
        }

        std::cout << "  my chunks: ";
        size_t i = 0, shown = 0;
        while (i < mine.size() && shown < 30)
        {
            size_t j = i;
            while (j + 1 < mine.size() && mine[j + 1] == mine[j] + 1) j++;
            if (shown) std::cout << ", ";
            std::cout << mine[i];
            if (j > i) std::cout << "-" << mine[j];
            i = j + 1;
            shown++;
        }
        if (i < mine.size()) std::cout << ", ...";
        std::cout << std::endl;

        uint32_t on_disk = 0;
        for (uint32_t chunk = 0; chunk < f.num_chunks; chunk++)
            on_disk += f.stored[chunk];
        std::cout << "  on my disk now: " << on_disk << " chunks in "
                  << store_dir << "/" << std::endl;
        std::cout << "  copies in the group: at least " << min_copies
                  << " per chunk (" << below << " chunks below " << REPLICAS
                  << ")" << std::endl;
    }
}

// /stats: numbers for the report
void Files::showStats() const
{
    std::cout << "Chunks received: " << stats.chunks_received << " ("
              << stats.bytes_received << " bytes)" << std::endl
              << "Fragments received: " << stats.frags_received
              << ", duplicates: " << stats.frags_duplicate << std::endl
              << "Requests sent: " << stats.requests_sent
              << ", repeated requests: " << stats.retransmit_requests
              << std::endl
              << "Checksum failures: " << stats.crc_failures << std::endl
              << "Fragments sent: " << stats.frags_sent
              << ", chunks served: " << stats.chunks_served << std::endl
              << "Downloading now: " << transfers.size() << " chunks"
              << std::endl;
}