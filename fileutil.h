#ifndef FILEUTIL_H
#define FILEUTIL_H

// Small helpers used by the file module (files.cpp, storage.cpp,
// transfer.cpp, download.cpp): checksum, hashing, text helpers.

#include <cstdint>
#include <string>
#include <vector>

// Big-endian number helpers, defined in protocol.cpp
void put32(std::vector<unsigned char>& packet, uint32_t value);
void put64(std::vector<unsigned char>& packet, uint64_t value);
uint32_t get32(const unsigned char* data);
uint64_t get64(const unsigned char* data);

// CRC32 checksum. Start with crc = 0 and call again with the next bytes
// to get the checksum of everything together.
uint32_t crcUpdate(uint32_t crc, const unsigned char* data, size_t length);

std::string baseName(const std::string& path);   // "dir/a.bin" -> "a.bin"
std::string trim(const std::string& text);       // remove spaces at both ends
std::string hex64(uint64_t value);               // 16 hex digits
uint64_t hashText(const std::string& text);      // text -> 64-bit number
bool contains(const std::vector<uint64_t>& list, uint64_t value);

#endif