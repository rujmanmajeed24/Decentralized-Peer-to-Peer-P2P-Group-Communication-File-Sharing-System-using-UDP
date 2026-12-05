#include "node.h"

#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <poll.h>
#include <random>
#include <unistd.h>

// Defined in Member A's protocol.cpp (big-endian helpers)
void put16(std::vector<unsigned char>& packet, uint16_t value);
void put64(std::vector<unsigned char>& packet, uint64_t value);
uint16_t get16(const unsigned char* data);
uint64_t get64(const unsigned char* data);

namespace
{
    const auto HEARTBEAT_EVERY = std::chrono::seconds(1);
    const auto DEAD_AFTER      = std::chrono::seconds(6);
    const auto DISCOVER_EVERY  = std::chrono::seconds(5);
    const size_t ENTRY_SIZE    = 14;   // id(8) + IPv4(4) + port(2)
    const size_t MAX_ENTRIES   = 80;

    volatile sig_atomic_t stop_requested = 0;
    void onSignal(int) { stop_requested = 1; }

    bool isLoopback(const in_addr& ip)
    {
        return (ntohl(ip.s_addr) >> 24) == 127;
    }

    std::string cleanName(const std::string& raw)
    {
        std::string name;
        for (unsigned char c : raw.substr(0, 32))
        {
            if (c >= 32 && c != 127) name += (char)c;
        }
        return name.empty() ? "unknown" : name;
    }
}

Node::Node(const std::string& name, const std::string& ip)
    : my_name(cleanName(name)), discovery_ip(ip), sock(-1), my_port(0),
      loss_percent(0), quitting(false)
{
    std::random_device rd;
    my_id = ((uint64_t)rd() << 32) | rd();
    session = rd();
}

bool Node::start(int port)
{
    in_addr check;
    if (inet_pton(AF_INET, discovery_ip.c_str(), &check) != 1)
    {
        std::cout << "Invalid discovery address: " << discovery_ip << std::endl;
        return false;
    }

    sock = createSocket(port);
    if (sock < 0) return false;
    my_port = port;

    int yes = 1;
    setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes));

    int buffer_size = 4 * 1024 * 1024;
    setsockopt(sock, SOL_SOCKET, SO_RCVBUF, &buffer_size, sizeof(buffer_size));

    return true;
}

std::vector<Peer> Node::activePeers() const
{
    std::vector<Peer> list;
    for (const auto& entry : peers) list.push_back(entry.second);
    return list;
}

const Peer* Node::findPeer(uint64_t peer_id) const
{
    auto it = peers.find(peer_id);
    return it == peers.end() ? nullptr : &it->second;
}

void Node::sendRaw(sockaddr_in address, uint8_t type,
                   const std::string& payload,
                   uint32_t sequence, uint32_t ack)
{
    PacketHeader header;
    header.magic = 0x5047;
    header.version = 1;
    header.type = type;
    header.flags = 0;
    header.header_length = 32;
    header.sender_id = my_id;
    header.session_id = session;
    header.sequence_no = sequence;
    header.ack_no = ack;
    header.payload_length = 0;

    std::vector<unsigned char> packet = encodePacket(header, payload);
    sendPacket(sock, address, packet);
}

bool Node::sendToPeer(uint64_t peer_id, uint8_t type,
                      const std::string& payload,
                      uint32_t sequence, uint32_t ack)
{
    const Peer* peer = findPeer(peer_id);
    if (!peer || payload.size() > MAX_PAYLOAD) return false;
    sendRaw(peer->address, type, payload, sequence, ack);
    return true;
}

void Node::onPacket(uint8_t type, PacketHandler handler)
{
    packet_handlers[type] = handler;
}
void Node::onJoin(JoinHandler handler)   { join_handlers.push_back(handler); }
void Node::onLeave(LeaveHandler handler) { leave_handlers.push_back(handler); }
void Node::onTick(TickHandler handler)   { tick_handlers.push_back(handler); }
void Node::onText(LineHandler handler)   { text_handler = handler; }
void Node::onCommand(const std::string& name, LineHandler handler)
{
    commands[name] = handler;
}

void Node::discover()
{
    for (int port = FIRST_PORT; port <= LAST_PORT; port++)
    {
        sockaddr_in address = createAddress(port);
        inet_pton(AF_INET, discovery_ip.c_str(), &address.sin_addr);
        sendRaw(address, MSG_DISCOVER, my_name);
    }
}

void Node::sendHeartbeats()
{
    for (const auto& entry : peers)
    {
        sendRaw(entry.second.address, MSG_HEARTBEAT, my_name);
    }
}

void Node::removeDeadPeers()
{
    std::vector<Peer> dead;
    for (const auto& entry : peers)
    {
        if (Clock::now() - entry.second.last_seen > DEAD_AFTER)
        {
            dead.push_back(entry.second);
        }
    }

    for (const Peer& peer : dead)
    {
        peers.erase(peer.id);
        std::cout << "* " << peer.name << " is not responding (crashed)"
                  << std::endl;
        for (auto& handler : leave_handlers) handler(peer, true);
    }
}

void Node::sendPeerList(const sockaddr_in& to, uint64_t skip_id)
{
    std::vector<Peer> list;
    for (const auto& entry : peers)
    {
        if (entry.first != skip_id) list.push_back(entry.second);
    }

    size_t start_index = 0;
    do
    {
        size_t count = std::min(MAX_ENTRIES, list.size() - start_index);
        std::vector<unsigned char> data;
        put16(data, (uint16_t)count);

        for (size_t i = start_index; i < start_index + count; i++)
        {
            put64(data, list[i].id);
            // s_addr is already in network (big-endian) byte order
            const unsigned char* ip =
                (const unsigned char*)&list[i].address.sin_addr.s_addr;
            data.insert(data.end(), ip, ip + 4);
            put16(data, ntohs(list[i].address.sin_port));
        }

        sendRaw(to, MSG_PEER_LIST, std::string(data.begin(), data.end()));
        start_index += count;
    }
    while (start_index < list.size());
}

void Node::handlePeerList(const std::string& payload, const sockaddr_in& from)
{
    if (payload.size() < 2) return;
    const unsigned char* data = (const unsigned char*)payload.data();
    size_t count = get16(data);
    if (payload.size() != 2 + count * ENTRY_SIZE) return;

    for (size_t i = 0; i < count; i++)
    {
        const unsigned char* entry = data + 2 + i * ENTRY_SIZE;
        uint64_t peer_id = get64(entry);
        if (peer_id == my_id || peers.count(peer_id) || departed.count(peer_id))
            continue;

        sockaddr_in address = createAddress(get16(entry + 12));
        memcpy(&address.sin_addr.s_addr, entry + 8, 4);

        // 127.x.x.x from another computer would point back to ourselves
        if (isLoopback(address.sin_addr) && !isLoopback(from.sin_addr))
            continue;

        sendRaw(address, MSG_JOIN, my_name);
    }
}

void Node::handlePacket()
{
    PacketHeader header;
    std::string payload;
    sockaddr_in from;

    if (!receivePacket(sock, header, payload, from)) return;
    if (header.sender_id == my_id) return;

    // Simulated packet loss for testing
    if (loss_percent > 0 && rand() % 100 < loss_percent) return;

    if (departed.count(header.sender_id)) return;

    if (header.type == MSG_LEAVE)
    {
        auto it = peers.find(header.sender_id);
        departed.insert(header.sender_id);
        if (it == peers.end()) return;

        Peer peer = it->second;
        peers.erase(it);
        std::cout << "* " << peer.name << " left the group" << std::endl;
        for (auto& handler : leave_handlers) handler(peer, false);
        return;
    }

    // DISCOVER is only a question. The sender becomes a member after
    // it sends JOIN.
    if (header.type == MSG_DISCOVER)
    {
        sendPeerList(from, header.sender_id);
        return;
    }

    bool is_new = !peers.count(header.sender_id);
    Peer& peer = peers[header.sender_id];
    if (is_new)
    {
        peer.id = header.sender_id;
        peer.name = "unknown";
    }
    peer.address = from;
    peer.last_seen = Clock::now();

    if (header.type == MSG_JOIN || header.type == MSG_JOIN_ACK ||
        header.type == MSG_HEARTBEAT)
    {
        peer.name = cleanName(payload);
    }

    // A PEER_LIST sender has no name in the packet, so greet it
    // and wait for its JOIN_ACK before announcing it
    if (header.type == MSG_PEER_LIST)
    {
        if (is_new)
        {
            peers.erase(header.sender_id);
            sendRaw(from, MSG_JOIN, my_name);
        }
        handlePeerList(payload, from);
        return;
    }

    if (is_new)
    {
        if (peer.name == "unknown") sendRaw(from, MSG_JOIN, my_name);
        std::cout << "* " << (peer.name == "unknown" ? "A peer" : peer.name)
                  << " joined (" << inet_ntoa(from.sin_addr) << ":"
                  << ntohs(from.sin_port) << ")" << std::endl;
        Peer copy = peer;
        for (auto& handler : join_handlers) handler(copy);
    }

    if (header.type == MSG_JOIN)
    {
        sendRaw(from, MSG_JOIN_ACK, my_name);
        sendPeerList(from, header.sender_id);
        return;
    }

    auto handler = packet_handlers.find(header.type);
    if (handler != packet_handlers.end() && peers.count(header.sender_id))
    {
        Peer copy = peers[header.sender_id];
        handler->second(copy, header, payload);
    }
}

void Node::handleLine(const std::string& line)
{
    if (line.empty()) return;

    if (line[0] != '/')
    {
        if (text_handler) text_handler(line);
        return;
    }

    size_t space = line.find(' ');
    std::string command = line.substr(1, space == std::string::npos
                                             ? std::string::npos : space - 1);
    std::string args = space == std::string::npos ? "" : line.substr(space + 1);

    if (command == "quit")
    {
        quitting = true;
    }
    else if (command == "peers")
    {
        std::cout << "Active peers: " << peers.size() << std::endl;
        for (const auto& entry : peers)
        {
            std::cout << "  " << entry.second.name << "  "
                      << inet_ntoa(entry.second.address.sin_addr) << ":"
                      << ntohs(entry.second.address.sin_port) << std::endl;
        }
    }
    else if (command == "loss")
    {
        loss_percent = std::max(0, std::min(90, atoi(args.c_str())));
        std::cout << "Dropping " << loss_percent
                  << "% of incoming packets" << std::endl;
    }
    else if (commands.count(command))
    {
        commands[command](args);
    }
    else
    {
        std::cout << "Commands: /peers  /loss <percent>  /quit";
        for (const auto& entry : commands) std::cout << "  /" << entry.first;
        std::cout << std::endl;
    }
}

void Node::run()
{
    signal(SIGINT, onSignal);
    signal(SIGTERM, onSignal);
    srand((unsigned)my_id);

    std::cout << "You are " << my_name << " on port " << my_port
              << ". Type a message, or /peers, /quit" << std::endl;

    Clock::time_point next_heartbeat = Clock::now();
    Clock::time_point next_discover = Clock::now();
    Clock::time_point next_tick = Clock::now();
    Clock::time_point quit_deadline;
    bool quit_started = false;
    int fast_discovers = 3;
    bool input_open = true;
    std::string input;

    while (true)
    {
        if (stop_requested) quitting = true;

        if (quitting)
        {
            if (!quit_started)
            {
                quit_started = true;
                quit_deadline = Clock::now() + std::chrono::seconds(3);
            }
            if (!busy || !busy() || Clock::now() > quit_deadline) break;
        }

        pollfd fds[2];
        fds[0] = { sock, POLLIN, 0 };
        fds[1] = { input_open && !quitting ? 0 : -1, POLLIN, 0 };

        int ready = poll(fds, 2, 50);
        if (ready < 0 && errno != EINTR) break;

        Clock::time_point now = Clock::now();

        // revents are only valid when poll() reports something
        if (ready > 0)
        {
            if (fds[0].revents & POLLIN) handlePacket();

            if (fds[1].revents & (POLLIN | POLLHUP))
            {
                char buffer[4096];
                ssize_t n = read(0, buffer, sizeof(buffer));
                if (n <= 0)
                {
                    input_open = false;
                    quitting = true;
                }
                else
                {
                    input.append(buffer, n);
                }

                size_t end;
                while (!quitting &&
                       (end = input.find('\n')) != std::string::npos)
                {
                    std::string line = input.substr(0, end);
                    input.erase(0, end + 1);
                    if (!line.empty() && line.back() == '\r') line.pop_back();
                    handleLine(line);
                }
            }
        }

        if (now >= next_discover)
        {
            discover();
            if (fast_discovers > 0) fast_discovers--;
            next_discover = now + (fast_discovers > 0
                ? std::chrono::seconds(1) : DISCOVER_EVERY);
        }

        if (now >= next_heartbeat)
        {
            sendHeartbeats();
            next_heartbeat = now + HEARTBEAT_EVERY;
        }

        if (now >= next_tick)
        {
            removeDeadPeers();
            for (auto& handler : tick_handlers) handler();
            next_tick = now + std::chrono::milliseconds(50);
        }
    }

    // Sent three times because LEAVE is not acknowledged
    for (int i = 0; i < 3; i++)
    {
        for (const auto& entry : peers)
        {
            sendRaw(entry.second.address, MSG_LEAVE, my_name);
        }
    }
    std::cout << "You left the group." << std::endl;
    close(sock);
}
