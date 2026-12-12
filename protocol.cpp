#include "protocol.h"

// Add a 16-bit number in big-endian order
void put16(vector<unsigned char>& packet, uint16_t value)
{
    packet.push_back((value >> 8) & 0xFF);
    packet.push_back(value & 0xFF);
}

// Add a 32-bit number in big-endian order
void put32(vector<unsigned char>& packet, uint32_t value)
{
    packet.push_back((value >> 24) & 0xFF);
    packet.push_back((value >> 16) & 0xFF);
    packet.push_back((value >> 8) & 0xFF);
    packet.push_back(value & 0xFF);
}

// Add a 64-bit number in big-endian order
void put64(vector<unsigned char>& packet, uint64_t value)
{
    for (int i = 7; i >= 0; i--)
    {
        packet.push_back((value >> (i * 8)) & 0xFF);
    }
}

// Read a 16-bit number
uint16_t get16(const unsigned char* data)
{
    return ((uint16_t)data[0] << 8) |
           (uint16_t)data[1];
}

// Read a 32-bit number
uint32_t get32(const unsigned char* data)
{
    return ((uint32_t)data[0] << 24) |
           ((uint32_t)data[1] << 16) |
           ((uint32_t)data[2] << 8) |
           (uint32_t)data[3];
}

// Read a 64-bit number
uint64_t get64(const unsigned char* data)
{
    uint64_t value = 0;

    for (int i = 0; i < 8; i++)
    {
        value = (value << 8) | data[i];
    }

    return value;
}

// Encode header and message
vector<unsigned char> encodePacket(PacketHeader header, string message)
{
    vector<unsigned char> packet;

    header.payload_length = message.length();

    put16(packet, header.magic);
    packet.push_back(header.version);
    packet.push_back(header.type);
    put16(packet, header.flags);
    put16(packet, header.header_length);
    put64(packet, header.sender_id);
    put32(packet, header.session_id);
    put32(packet, header.sequence_no);
    put32(packet, header.ack_no);
    put32(packet, header.payload_length);

    for (size_t i = 0; i < message.length(); i++)
    {
        packet.push_back((unsigned char)message[i]);
    }

    return packet;
}

// Decode received packet
bool decodePacket(const unsigned char* data, int length,
                  PacketHeader& header, string& message)
{
    if (length < 32)
    {
        return false;
    }

    header.magic = get16(data);
    header.version = data[2];
    header.type = data[3];
    header.flags = get16(data + 4);
    header.header_length = get16(data + 6);
    header.sender_id = get64(data + 8);
    header.session_id = get32(data + 16);
    header.sequence_no = get32(data + 20);
    header.ack_no = get32(data + 24);
    header.payload_length = get32(data + 28);

    if (header.magic != 0x5047 || header.version != 1)
    {
        return false;
    }

        if (header.header_length != 32 ||
        header.payload_length != (uint32_t)(length - 32))
    {
        return false;
    }

    message.clear();

    for (int i = 32; i < length; i++)
    {
        message += (char)data[i];
    }

    return true;
}