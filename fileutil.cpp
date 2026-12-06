#include "fileutil.h"

#include <algorithm>
#include <cstdio>

// ---------- CRC32 (detects corrupted data) ----------
// We build a lookup table once, then every byte is one table lookup.
static uint32_t crc_table[256];
static bool crc_ready = false;

static void makeCrcTable()
{
    for (uint32_t i = 0; i < 256; i++)
    {
        uint32_t c = i;
        for (int bit = 0; bit < 8; bit++)
        {
            c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        crc_table[i] = c;
    }
    crc_ready = true;
}

uint32_t crcUpdate(uint32_t crc, const unsigned char* data, size_t length)
{
    if (!crc_ready) makeCrcTable();
    crc = ~crc;
    for (size_t i = 0; i < length; i++)
    {
        crc = crc_table[(crc ^ data[i]) & 0xFF] ^ (crc >> 8);
    }
    return ~crc;
}

// ---------- small helpers ----------
std::string baseName(const std::string& path)
{
    size_t slash = path.find_last_of("/\\");
    return slash == std::string::npos ? path : path.substr(slash + 1);
}

std::string trim(const std::string& text)
{
    size_t start = text.find_first_not_of(" \t");
    if (start == std::string::npos) return "";
    size_t end = text.find_last_not_of(" \t");
    return text.substr(start, end - start + 1);
}

std::string hex64(uint64_t value)
{
    char buffer[17];
    snprintf(buffer, sizeof(buffer), "%016llx", (unsigned long long)value);
    return buffer;
}

// 64-bit FNV-1a hash: turns text into a number
uint64_t hashText(const std::string& text)
{
    uint64_t h = 1469598103934665603ULL;
    for (unsigned char c : text)
    {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

bool contains(const std::vector<uint64_t>& list, uint64_t value)
{
    return std::find(list.begin(), list.end(), value) != list.end();
}