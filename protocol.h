#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <iostream>
#include <string>
#include <vector>
#include <cstdint>

using namespace std;

struct PacketHeader
{
    uint16_t magic;
    uint8_t version;
    uint8_t type;
    uint16_t flags;
    uint16_t header_length;
    uint64_t sender_id;
    uint32_t session_id;
    uint32_t sequence_no;
    uint32_t ack_no;
    uint32_t payload_length;
};

vector<unsigned char> encodePacket(PacketHeader header, string message);

bool decodePacket(const unsigned char* data, int length,
                  PacketHeader& header, string& message);

#endif