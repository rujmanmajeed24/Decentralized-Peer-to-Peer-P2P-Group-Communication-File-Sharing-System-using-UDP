#include "files.h"
#include "fileutil.h"

#include <algorithm>
#include <cstring>
#include <fstream>

// transfer.cpp: FUNCTION 3, reliable transfer of chunks over UDP.
// A chunk is sent as small fragments. The receiver keeps a list of the
// fragments it has and asks again only for the missing ones (selective
// repeat). A CRC32 checks the finished chunk. If a source stops answering,
// the transfer moves to another peer that has the chunk.

bool Files::isSuspect(uint64_t peer_id) const
{
    auto it = suspect.find(peer_id);
    return it != suspect.end() && it->second > Clock::now();
}

// Choose a peer that has the chunk: not the excluded one, not a peer that
// stopped answering, and not one that already serves "cap" transfers.
// Among the rest the peer with the fewest transfers wins (ties: random).
// Returns 0 if nobody fits.
uint64_t Files::pickSource(const FileInfo& f, uint32_t chunk, uint64_t exclude,
                           size_t cap) const
{
    std::vector<uint64_t> best;
    size_t best_load = cap;
    for (const Peer& peer : node.activePeers())
    {
        if (peer.id == exclude || isSuspect(peer.id)) continue;
        if (!peerHas(peer.id, f.file_id, chunk)) continue;

        size_t load = 0;
        for (const auto& t : transfers)
            if (t.second.source == peer.id) load++;

        if (load >= cap) continue;
        if (load < best_load) { best.clear(); best_load = load; }
        if (load == best_load) best.push_back(peer.id);
    }
    if (best.empty()) return 0;
    return best[rand() % best.size()];
}

void Files::beginTransfer(FileInfo& f, uint32_t chunk, uint64_t source,
                          bool for_download)
{
    Transfer t;
    t.file_id = f.file_id;
    t.chunk = chunk;
    t.source = source;
    t.length = chunkLength(f, chunk);
    t.frag_total = (t.length + FRAGMENT_SIZE - 1) / FRAGMENT_SIZE;
    t.got.assign(t.frag_total, false);
    t.got_count = 0;
    t.data.assign(t.length, '\0');
    t.crc = 0;
    t.have_crc = false;
    t.attempts = 0;
    t.last_progress = Clock::now();
    t.backup_source = 0;
    t.download = for_download;

    Transfer& stored = transfers[ChunkKey(f.file_id, chunk)] = t;
    sendRequest(stored);
}

// CHUNK_REQUEST payload: file_id(8) chunk(4) mask_bytes(1) mask
// The mask has one bit for every fragment that is still missing.
void Files::sendRequestTo(Transfer& t, uint64_t peer_id)
{
    size_t mask_bytes = (t.frag_total + 7) / 8;

    std::vector<unsigned char> data;
    put64(data, t.file_id);
    put32(data, t.chunk);
    data.push_back((unsigned char)mask_bytes);
    for (size_t b = 0; b < mask_bytes; b++)
    {
        unsigned char byte = 0;
        for (int k = 0; k < 8; k++)
        {
            size_t i = b * 8 + k;
            if (i < t.frag_total && !t.got[i]) byte |= (unsigned char)(1 << k);
        }
        data.push_back(byte);
    }

    node.sendToPeer(peer_id, MSG_CHUNK_REQUEST,
                    std::string(data.begin(), data.end()));
    stats.requests_sent++;
}

void Files::sendRequest(Transfer& t)
{
    sendRequestTo(t, t.source);
    if (t.backup_source) sendRequestTo(t, t.backup_source);
}

// A source failed. If a second peer was asked too (end-game), it takes over.
// Returns true when nobody is left and the transfer must be removed.
bool Files::dropSource(Transfer& t, uint64_t peer_id)
{
    if (t.backup_source == peer_id) t.backup_source = 0;
    if (t.source != peer_id) return false;

    if (t.backup_source && node.findPeer(t.backup_source))
    {
        t.source = t.backup_source;
        t.backup_source = 0;
        t.attempts = 0;
        t.last_progress = Clock::now();
        sendRequest(t);
        return false;
    }
    return true;
}

// I am the source: send the fragments that were asked for
void Files::onChunkRequest(const Peer& from, const PacketHeader&,
                           const std::string& payload)
{
    if (payload.size() < 13) return;
    const unsigned char* d = (const unsigned char*)payload.data();
    uint64_t file_id = get64(d);
    uint32_t chunk = get32(d + 8);
    size_t mask_bytes = d[12];
    if (payload.size() != 13 + mask_bytes) return;

    std::string data;
    auto it = files.find(file_id);
    bool ok = it != files.end() && chunk < it->second.num_chunks &&
              readChunk(it->second, chunk, data);

    if (!ok)
    {
        std::vector<unsigned char> nack;
        put64(nack, file_id);
        put32(nack, chunk);
        node.sendToPeer(from.id, MSG_CHUNK_NACK,
                        std::string(nack.begin(), nack.end()));
        return;
    }

    uint32_t crc = crcUpdate(0, (const unsigned char*)data.data(), data.size());
    size_t total = (data.size() + FRAGMENT_SIZE - 1) / FRAGMENT_SIZE;

    for (size_t i = 0; i < total; i++)
    {
        if (i / 8 >= mask_bytes) break;
        if (!((d[13 + i / 8] >> (i % 8)) & 1)) continue;

        // CHUNK_DATA payload: file_id(8) chunk(4) index(1) total(1) crc(4) data
        std::vector<unsigned char> packet;
        put64(packet, file_id);
        put32(packet, chunk);
        packet.push_back((unsigned char)i);
        packet.push_back((unsigned char)total);
        put32(packet, crc);

        std::string out(packet.begin(), packet.end());
        out += data.substr(i * FRAGMENT_SIZE, FRAGMENT_SIZE);
        node.sendToPeer(from.id, MSG_CHUNK_DATA, out);
        stats.frags_sent++;
    }
}

// I asked for this chunk: collect the fragments
void Files::onChunkData(const Peer&, const PacketHeader&,
                        const std::string& payload)
{
    if (payload.size() < 18) return;
    const unsigned char* d = (const unsigned char*)payload.data();
    uint64_t file_id = get64(d);
    uint32_t chunk = get32(d + 8);
    uint32_t index = d[12];
    uint32_t total = d[13];
    uint32_t crc = get32(d + 14);
    size_t length = payload.size() - 18;

    auto it = transfers.find(ChunkKey(file_id, chunk));
    if (it == transfers.end()) return;          // late copy of a finished chunk
    Transfer& t = it->second;

    if (total != t.frag_total || index >= total) return;
    size_t expected = (index + 1 == total) ? t.length - index * FRAGMENT_SIZE
                                           : FRAGMENT_SIZE;
    if (length != expected) return;

    if (!t.have_crc) { t.crc = crc; t.have_crc = true; }
    else if (t.crc != crc) return;

    if (t.got[index])                           // duplicate fragment
    {
        stats.frags_duplicate++;
        return;
    }

    memcpy(&t.data[index * FRAGMENT_SIZE], d + 18, length);
    t.got[index] = true;
    t.got_count++;
    t.attempts = 0;
    t.last_progress = Clock::now();
    stats.frags_received++;

    if (t.got_count == t.frag_total) finishTransfer(it->first);
}

// All fragments are here: check the checksum, then store the chunk
void Files::finishTransfer(const ChunkKey& key)
{
    Transfer& t = transfers[key];

    uint32_t crc = crcUpdate(0, (const unsigned char*)t.data.data(),
                             t.data.size());
    if (crc != t.crc)
    {
        // Damaged: throw everything away and ask again
        stats.crc_failures++;
        t.got.assign(t.frag_total, false);
        t.got_count = 0;
        t.have_crc = false;
        t.last_progress = Clock::now();
        sendRequest(t);
        return;
    }

    FileInfo& f = files[t.file_id];
    uint32_t chunk = t.chunk;
    bool mine = contains(holdersOf(t.file_id, chunk), node.id());

    // A chunk of my own share goes into my store. Any other chunk that was
    // fetched for a /download is kept as a temporary .part file.
    if (mine || !t.download)
    {
        saveChunk(f, chunk, t.data);
    }
    else
    {
        std::ofstream out(partPath(f, chunk), std::ios::binary | std::ios::trunc);
        out.write(t.data.data(), t.data.size());
        auto dl = downloads.find(t.file_id);
        if (out && dl != downloads.end()) dl->second.parts.insert(chunk);
    }

    if (t.download)
    {
        auto dl = downloads.find(t.file_id);
        if (dl != downloads.end())
        {
            const Peer* p = node.findPeer(t.source);
            dl->second.from[p ? p->name : "?"]++;
        }
    }

    stats.chunks_received++;
    stats.bytes_received += t.data.size();

    std::vector<unsigned char> ack;
    put64(ack, t.file_id);
    put32(ack, chunk);
    node.sendToPeer(t.source, MSG_CHUNK_ACK, std::string(ack.begin(), ack.end()));

    transfers.erase(key);
}

void Files::onChunkAck(const Peer&, const PacketHeader&, const std::string&)
{
    stats.chunks_served++;
}

// The source says it does not have the chunk: remember it, ask someone else
void Files::onChunkNack(const Peer& from, const PacketHeader&,
                        const std::string& payload)
{
    if (payload.size() != 12) return;
    const unsigned char* d = (const unsigned char*)payload.data();
    uint64_t file_id = get64(d);
    uint32_t chunk = get32(d + 8);

    auto peer = peer_have.find(from.id);
    if (peer != peer_have.end())
    {
        auto file = peer->second.find(file_id);
        if (file != peer->second.end() && chunk < file->second.size())
            file->second[chunk] = false;
    }

    auto it = transfers.find(ChunkKey(file_id, chunk));
    if (it != transfers.end() && dropSource(it->second, from.id))
        transfers.erase(it);
}

// A peer left or crashed: forget what it had and restart its transfers
void Files::onLeave(const Peer& peer)
{
    peer_have.erase(peer.id);

    suspect.erase(peer.id);
    for (auto it = transfers.begin(); it != transfers.end();)
    {
        if (dropSource(it->second, peer.id)) it = transfers.erase(it);
        else ++it;
    }
    next_sync = Clock::now();                   // look for new sources now
}

// Called every 50 ms: ask again for fragments that did not arrive
void Files::checkTransfers()
{
    Clock::time_point now = Clock::now();

    // Selective repeat: only the missing fragments are asked for again.
    // A peer that stays silent is avoided for a few seconds, and after
    // too many tries the transfer moves to another peer (fault tolerance).
    for (auto it = transfers.begin(); it != transfers.end();)
    {
        Transfer& t = it->second;
        if (now - t.last_progress < RETRY_AFTER) { ++it; continue; }

        t.attempts++;
        if (t.attempts >= SUSPECT_AFTER) suspect[t.source] = now + SUSPECT_FOR;

        if (t.attempts > MAX_ATTEMPTS || !node.findPeer(t.source))
        {
            if (dropSource(t, t.source)) it = transfers.erase(it);
            else ++it;                          // the second peer took over
            continue;
        }

        t.last_progress = now;
        stats.retransmit_requests++;
        sendRequest(t);
        ++it;
    }
}