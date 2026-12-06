#include "files.h"
#include "fileutil.h"

#include <algorithm>
#include <fstream>
#include <iomanip>
#include <unistd.h>

// download.cpp: FUNCTION 5, multi-source download and fault tolerance.
// 1. Chunks I already store are used from my own disk.
// 2. The other chunks are fetched from several peers at the same time.
//    The first chunk is random, after that the rarest chunk goes first.
// 3. When only requested chunks are left ("end-game"), a second peer is
//    asked for each of them too, and the first answer wins.
// 4. If a peer dies, its transfers move to another peer that has the chunk.
// 5. At the end the pieces are joined and the whole-file CRC is checked.

std::string Files::partPath(const FileInfo& f, uint32_t chunk) const
{
    return dl_dir + "/" + hex64(f.file_id) + "_" +
           std::to_string(chunk) + ".part";
}

void Files::download(const std::string& name)
{
    if (name.empty())
    {
        std::cout << "Usage: /download <file name>   (see /files)" << std::endl;
        return;
    }

    // exact name first, then names that start with the text
    std::vector<uint64_t> found;
    for (const auto& entry : files)
        if (entry.second.name == name) found.push_back(entry.first);
    if (found.empty())
        for (const auto& entry : files)
            if (entry.second.name.compare(0, name.size(), name) == 0)
                found.push_back(entry.first);

    if (found.empty())
    {
        std::cout << "No file called " << name << ". Use /files" << std::endl;
        return;
    }
    if (found.size() > 1)
    {
        std::cout << "More than one file matches, write the full name."
                  << std::endl;
        return;
    }

    FileInfo& f = files[found[0]];
    if (downloads.count(f.file_id))
    {
        std::cout << "Already downloading " << f.name << std::endl;
        return;
    }

    Download d;
    d.file_id = f.file_id;
    d.started = Clock::now();
    downloads[f.file_id] = d;

    uint32_t local = 0;
    for (uint32_t c = 0; c < f.num_chunks; c++) local += f.stored[c];
    std::cout << "Downloading " << f.name << ": " << f.num_chunks
              << " chunks (" << local << " are already on my disk)"
              << std::endl;
}

void Files::downloadStep()
{
    for (auto it = downloads.begin(); it != downloads.end();)
    {
        Download& d = it->second;
        FileInfo& f = files[d.file_id];

        // which chunks do I still need, and which of those nobody is fetching
        std::vector<uint32_t> remaining, idle;
        for (uint32_t c = 0; c < f.num_chunks; c++)
        {
            if (f.stored[c] || d.parts.count(c)) continue;
            remaining.push_back(c);
            if (!transfers.count(ChunkKey(f.file_id, c))) idle.push_back(c);
        }

        if (remaining.empty())
        {
            if (finishDownload(d, f)) it = downloads.erase(it);
            else ++it;
            continue;
        }

        // progress lines at 25%, 50%, 75%
        uint32_t done = f.num_chunks - (uint32_t)remaining.size();
        uint32_t percent = 100 * done / f.num_chunks;
        while (d.next_percent < 100 && percent >= d.next_percent)
        {
            std::cout << "  ... " << f.name << " " << d.next_percent << "%"
                      << std::endl;
            d.next_percent += 25;
        }

        size_t running = 0;
        for (const auto& t : transfers)
            if (t.second.download && t.second.file_id == f.file_id) running++;

        // rarest first: sort the idle chunks by the number of peers that
        // have them (fewest first)
        if (!idle.empty() && running < MAX_DL_IN_FLIGHT)
        {
            struct Candidate { uint32_t chunk; int peers; int tie; };
            std::vector<Candidate> list;
            for (uint32_t c : idle)
            {
                int peers = 0;
                for (const Peer& p : node.activePeers())
                    if (!isSuspect(p.id) && peerHas(p.id, f.file_id, c)) peers++;
                if (peers > 0) list.push_back({c, peers, rand()});
            }

            std::sort(list.begin(), list.end(),
                [](const Candidate& a, const Candidate& b)
                {
                    return a.peers != b.peers ? a.peers < b.peers : a.tie < b.tie;
                });

            // the very first chunk is random, so that I can start sharing
            // something quickly
            if (!d.picked_first && !list.empty())
            {
                std::swap(list[0], list[rand() % list.size()]);
                d.picked_first = true;
            }

            for (const Candidate& cand : list)
            {
                if (running >= MAX_DL_IN_FLIGHT) break;
                uint64_t source = pickSource(f, cand.chunk, 0, MAX_DL_PER_SOURCE);
                if (!source) continue;
                beginTransfer(f, cand.chunk, source, true);
                running++;
            }
        }

        // end-game: everything left is already requested, so ask a second
        // peer for each chunk. Whoever answers first completes it.
        if (idle.empty())
        {
            uint32_t extra = 0;
            for (uint32_t c : remaining)
            {
                auto t = transfers.find(ChunkKey(f.file_id, c));
                if (t == transfers.end() || t->second.backup_source) continue;
                uint64_t backup = pickSource(f, c, t->second.source,
                                             MAX_DL_PER_SOURCE + 4);
                if (!backup) continue;
                t->second.backup_source = backup;
                sendRequestTo(t->second, backup);
                extra++;
            }
            if (extra && !d.endgame)
            {
                d.endgame = true;
                std::cout << "  ... end-game: asking a second peer for the "
                          << "last " << remaining.size() << " chunks"
                          << std::endl;
            }
        }
        ++it;
    }
}

// All chunks are here: join them and check the checksum of the whole file.
// Returns false if a chunk has disappeared (it will be fetched again).
bool Files::finishDownload(Download& d, FileInfo& f)
{
    std::string path = dl_dir + "/" + f.name;
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    uint32_t crc = 0;

    for (uint32_t c = 0; c < f.num_chunks; c++)
    {
        std::string data;
        bool ok = false;
        if (f.stored[c]) ok = readChunk(f, c, data);
        else
        {
            std::ifstream in(partPath(f, c), std::ios::binary);
            data.assign(chunkLength(f, c), '\0');
            if (in)
            {
                in.read(&data[0], data.size());
                ok = (size_t)in.gcount() == data.size();
            }
        }

        if (!ok)
        {
            d.parts.erase(c);                   // fetch it again
            return false;
        }

        crc = crcUpdate(crc, (const unsigned char*)data.data(), data.size());
        out.write(data.data(), data.size());
    }
    out.close();

    double seconds = std::chrono::duration_cast<std::chrono::milliseconds>(
                         Clock::now() - d.started).count() / 1000.0;

    uint32_t fetched = 0;
    for (const auto& entry : d.from) fetched += entry.second;

    std::cout << "* Download complete: " << path << " (" << f.size
              << " bytes) in " << std::fixed << std::setprecision(2)
              << seconds << " s, checksum "
              << (crc == f.file_crc ? "OK" : "WRONG!") << std::defaultfloat
              << std::endl;
    std::cout << "  chunks: " << (f.num_chunks - fetched)
              << " from my own disk";
    for (const auto& entry : d.from)
        std::cout << ", " << entry.second << " from " << entry.first;
    std::cout << std::endl;

    for (uint32_t c : d.parts) unlink(partPath(f, c).c_str());
    return true;
}