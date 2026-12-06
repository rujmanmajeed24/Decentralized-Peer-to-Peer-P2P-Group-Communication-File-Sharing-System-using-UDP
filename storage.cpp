#include "files.h"
#include "fileutil.h"

#include <algorithm>
#include <fstream>
#include <unistd.h>

// storage.cpp: FUNCTION 4, file storage and replication.
//   - which peers must store which chunk (rendezvous hashing)
//   - reading and writing chunks in the store folder
//   - sync(): fetch missing chunks, delete extra copies, release the
//     original file once the group has everything

namespace
{
    // Mixes the bits of a number so that similar inputs give very different
    // outputs (the "splitmix64" function).
    uint64_t mix64(uint64_t x)
    {
        x += 0x9E3779B97F4A7C15ULL;
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
        x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
        return x ^ (x >> 31);
    }

    // The "score" of a peer for one chunk. Every peer computes the same
    // number, so everybody agrees on the winners without talking.
    uint64_t score(uint64_t file_id, uint32_t chunk, uint64_t peer_id)
    {
        return mix64(mix64(file_id ^ mix64(peer_id)) + chunk);
    }
}

// Rule ("rendezvous hashing"): for every chunk each peer gets a score.
// The REPLICAS peers with the highest scores must store that chunk.
// When a peer joins or leaves, only the chunks it wins or loses move.

std::vector<uint64_t> Files::members() const
{
    std::vector<uint64_t> ids;
    ids.push_back(node.id());
    for (const Peer& peer : node.activePeers()) ids.push_back(peer.id);
    return ids;
}

std::vector<uint64_t> Files::holdersAmong(const std::vector<uint64_t>& members,
                                          uint64_t file_id,
                                          uint32_t chunk) const
{
    std::vector<uint64_t> ids = members;

    std::sort(ids.begin(), ids.end(), [&](uint64_t a, uint64_t b)
    {
        uint64_t sa = score(file_id, chunk, a);
        uint64_t sb = score(file_id, chunk, b);
        return sa != sb ? sa > sb : a > b;
    });

    if (ids.size() > REPLICAS) ids.resize(REPLICAS);
    return ids;
}

std::vector<uint64_t> Files::holdersOf(uint64_t file_id, uint32_t chunk) const
{
    return holdersAmong(members(), file_id, chunk);
}

std::string Files::chunkPath(const FileInfo& f, uint32_t chunk) const
{
    return store_dir + "/" + hex64(f.file_id) + "_" +
           std::to_string(chunk) + ".chunk";
}

// The last chunk of a file is usually shorter
uint32_t Files::chunkLength(const FileInfo& f, uint32_t chunk) const
{
    if (chunk + 1 < f.num_chunks) return f.chunk_size;
    return (uint32_t)(f.size - (uint64_t)chunk * f.chunk_size);
}

// Read a chunk from my store, or from the original file if I still have it
bool Files::readChunk(const FileInfo& f, uint32_t chunk, std::string& out) const
{
    std::string path;
    uint64_t offset = 0;
    if (f.stored[chunk]) path = chunkPath(f, chunk);
    else if (!f.path.empty())
    {
        path = f.path;
        offset = (uint64_t)chunk * f.chunk_size;
    }
    else return false;

    std::ifstream in(path, std::ios::binary);
    if (!in) return false;

    uint32_t length = chunkLength(f, chunk);
    out.assign(length, '\0');
    in.seekg(offset);
    in.read(&out[0], length);
    return (uint32_t)in.gcount() == length;
}

void Files::saveChunk(FileInfo& f, uint32_t chunk, const std::string& data)
{
    std::ofstream out(chunkPath(f, chunk), std::ios::binary | std::ios::trunc);
    out.write(data.data(), data.size());
    if (!out) return;
    f.stored[chunk] = true;
    have_dirty = true;
}

void Files::dropChunk(FileInfo& f, uint32_t chunk)
{
    unlink(chunkPath(f, chunk).c_str());
    f.stored[chunk] = false;
    have_dirty = true;
}

bool Files::peerHas(uint64_t peer_id, uint64_t file_id, uint32_t chunk) const
{
    auto peer = peer_have.find(peer_id);
    if (peer == peer_have.end()) return false;
    auto file = peer->second.find(file_id);
    if (file == peer->second.end()) return false;
    return chunk < file->second.size() && file->second[chunk];
}

// Called a few times per second.
//  - chunks that belong to me but are missing are downloaded
//  - chunks that do not belong to me are deleted once all their owners
//    have them
//  - when every owner has every chunk, the original file is released
void Files::sync()
{
    std::vector<uint64_t> ids = members();

    for (auto& entry : files)
    {
        FileInfo& f = entry.second;
        bool missing = false;
        bool everything_safe = true;

        for (uint32_t c = 0; c < f.num_chunks; c++)
        {
            std::vector<uint64_t> holders = holdersAmong(ids, f.file_id, c);
            bool mine = contains(holders, node.id());

            bool all_have = true;
            for (uint64_t h : holders)
            {
                bool has = (h == node.id()) ? (bool)f.stored[c]
                                            : peerHas(h, f.file_id, c);
                if (!has) { all_have = false; break; }
            }
            if (!all_have) everything_safe = false;

            if (mine && !f.stored[c])
            {
                missing = true;
                if (!transfers.count(ChunkKey(f.file_id, c))) tryStart(f, c);
            }
            else if (!mine && f.stored[c] && all_have)
            {
                dropChunk(f, c);                // extra copy, not needed
            }
        }

        // Tell the user once when my part of a file is complete
        if (missing) f.reported = false;
        else if (!f.reported)
        {
            f.reported = true;
            uint32_t count = 0;
            for (uint32_t c = 0; c < f.num_chunks; c++) count += f.stored[c];
            std::cout << "* My share of " << f.name << " is stored ("
                      << count << " chunks)" << std::endl;
        }

        // The group no longer needs my original file
        if (!f.path.empty() && everything_safe && ids.size() > 1)
        {
            f.path.clear();
            have_dirty = true;
            std::cout << "* " << f.name << " is fully replicated; the group "
                      << "no longer reads my original file" << std::endl;
        }
    }
}

// Replication: fetch a chunk that belongs to me
void Files::tryStart(FileInfo& f, uint32_t chunk)
{
    size_t running = 0;
    for (const auto& t : transfers)
        if (!t.second.download) running++;
    if (running >= MAX_IN_FLIGHT) return;

    uint64_t source = pickSource(f, chunk, 0, MAX_PER_SOURCE);
    if (source) beginTransfer(f, chunk, source, false);
}