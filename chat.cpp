#include "chat.h"
#include "reliability.h"

// Defined in Member A's protocol.cpp
void put64(std::vector<unsigned char>& packet, uint64_t value);
uint64_t get64(const unsigned char* data);

namespace
{
    const auto RESEND_AFTER = std::chrono::milliseconds(300);
}

Chat::Chat(Node& n) : node(n)
{
    node.onText([this](const std::string& line) { send(line); });

    node.onPacket(MSG_CHAT,
        [this](const Peer& p, const PacketHeader& h, const std::string& data)
        { onChat(p, h, data); });

    node.onPacket(MSG_ACK,
        [this](const Peer& p, const PacketHeader& h, const std::string&)
        { onAck(p, h); });

    node.onTick([this]() { onTick(); });
    node.setBusyCheck([this]() { return pending(); });

    // The state of a peer is kept when it times out. If the same peer
    // comes back (short network problem), delivery continues in order.
    // A restarted program has a new ID, so it starts from zero.
    node.onLeave([this](const Peer& peer, bool crashed)
    {
        if (!crashed)
        {
            outgoing.erase(peer.id);
            expected.erase(peer.id);
        }
    });
}

void Chat::send(const std::string& text)
{
    std::vector<Peer> peers = node.activePeers();
    if (peers.empty())
    {
        std::cout << "No other peers yet, message not sent." << std::endl;
        return;
    }

    size_t start = 0;
    while (start < text.size())
    {
        size_t length = std::min(MAX_TEXT, text.size() - start);
        if (start + length < text.size())
        {
            // do not cut a UTF-8 character in half
            size_t cut = length;
            while (cut > 0 && (text[start + cut] & 0xC0) == 0x80) cut--;
            if (cut > 0) length = cut;
        }
        std::string part = text.substr(start, length);
        start += length;

        for (const Peer& peer : peers)
        {
            outgoing[peer.id].queue.push_back(part);
            if (!outgoing[peer.id].in_flight) transmit(peer.id);
        }
    }
}

void Chat::transmit(uint64_t peer_id)
{
    Outgoing& out = outgoing[peer_id];
    if (out.queue.empty() || !node.findPeer(peer_id)) return;

    std::vector<unsigned char> destination;
    put64(destination, peer_id);
    std::string payload(destination.begin(), destination.end());
    payload += out.queue.front();

    node.sendToPeer(peer_id, MSG_CHAT, payload, out.sequence);
    out.in_flight = true;
    out.sent_at = Clock::now();
}

void Chat::onChat(const Peer& peer, const PacketHeader& header,
                  const std::string& payload)
{
    if (payload.size() < 8) return;

    // Ignore messages meant for an earlier program on this port
    if (get64((const unsigned char*)payload.data()) != node.id()) return;

    uint32_t& next = expected[peer.id];

    // The sender waits for each ACK, so a newer number cannot be valid
    if (header.sequence_no > next) return;

    if (header.sequence_no == next)
    {
        std::cout << "[" << peer.name << "] " << payload.substr(8)
                  << std::endl;
        next++;
    }

    // Always ACK, also duplicates, because the first ACK may be lost
    sendACK(node.socketFd(), peer.address, node.id(), header.sequence_no);
}

void Chat::onAck(const Peer& peer, const PacketHeader& header)
{
    Outgoing& out = outgoing[peer.id];
    if (!out.in_flight || header.ack_no != out.sequence) return;

    out.queue.pop_front();
    out.sequence++;
    out.in_flight = false;
    transmit(peer.id);
}

void Chat::onTick()
{
    for (auto& entry : outgoing)
    {
        Outgoing& out = entry.second;
        if (out.queue.empty()) continue;

        if (!out.in_flight || Clock::now() - out.sent_at >= RESEND_AFTER)
        {
            transmit(entry.first);
        }
    }
}

bool Chat::pending() const
{
    for (const auto& entry : outgoing)
    {
        if (!entry.second.queue.empty() && node.findPeer(entry.first))
            return true;
    }
    return false;
}
