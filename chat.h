#ifndef CHAT_H
#define CHAT_H

#include "node.h"

#include <deque>
#include <map>
#include <string>

class Chat
{
public:
    explicit Chat(Node& node);

    void send(const std::string& text);

private:
    // CHAT payload = destination peer ID (8 bytes) + text
    static constexpr size_t MAX_TEXT = MAX_PAYLOAD - 8;

    struct Outgoing
    {
        std::deque<std::string> queue;
        uint32_t sequence = 0;
        bool in_flight = false;
        Clock::time_point sent_at;
    };

    Node& node;
    std::map<uint64_t, Outgoing> outgoing;
    std::map<uint64_t, uint32_t> expected;

    void transmit(uint64_t peer_id);
    void onChat(const Peer& peer, const PacketHeader& header,
                const std::string& payload);
    void onAck(const Peer& peer, const PacketHeader& header);
    void onTick();
    bool pending() const;
};

#endif
