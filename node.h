#ifndef NODE_H
#define NODE_H

#include "network.h"

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <vector>

// Message types. 6 and 7 are Member A's values.
const uint8_t MSG_JOIN      = 1;
const uint8_t MSG_JOIN_ACK  = 2;
const uint8_t MSG_LEAVE     = 3;
const uint8_t MSG_HEARTBEAT = 4;
const uint8_t MSG_PEER_LIST = 5;
const uint8_t MSG_CHAT      = 6;
const uint8_t MSG_ACK       = 7;
// 8, 9, 10 and 20 upwards are free for file sharing (Member C)
const uint8_t MSG_DISCOVER  = 11;

// Member A receives into a 1200 byte buffer and the header takes 32 bytes
const size_t MAX_PAYLOAD = 1168;

const int FIRST_PORT = 5001;
const int LAST_PORT  = 5050;

typedef std::chrono::steady_clock Clock;

struct Peer
{
    uint64_t id;
    sockaddr_in address;
    std::string name;
    Clock::time_point last_seen;
};

class Node
{
public:
    typedef std::function<void(const Peer&, const PacketHeader&,
                               const std::string&)> PacketHandler;
    typedef std::function<void(const Peer&)> JoinHandler;
    typedef std::function<void(const Peer&, bool crashed)> LeaveHandler;
    typedef std::function<void()> TickHandler;
    typedef std::function<void(const std::string&)> LineHandler;

    Node(const std::string& name, const std::string& discovery_ip);

    bool start(int port);
    void run();

    uint64_t id() const { return my_id; }
    int socketFd() const { return sock; }
    std::vector<Peer> activePeers() const;
    const Peer* findPeer(uint64_t peer_id) const;

    // Sends one packet (not reliable). False if the peer is not active
    // or the payload is too big.
    bool sendToPeer(uint64_t peer_id, uint8_t type,
                    const std::string& payload,
                    uint32_t sequence = 0, uint32_t ack = 0);

    void onPacket(uint8_t type, PacketHandler handler);
    void onJoin(JoinHandler handler);
    void onLeave(LeaveHandler handler);
    void onTick(TickHandler handler);
    void onCommand(const std::string& name, LineHandler handler);
    void onText(LineHandler handler);

    // Quit waits (at most 3 s) while this returns true
    void setBusyCheck(std::function<bool()> check) { busy = check; }

private:
    uint64_t my_id;
    uint32_t session;
    std::string my_name;
    std::string discovery_ip;
    int sock;
    int my_port;
    int loss_percent;
    bool quitting;

    std::map<uint64_t, Peer> peers;
    std::set<uint64_t> departed;

    std::map<uint8_t, PacketHandler> packet_handlers;
    std::vector<JoinHandler> join_handlers;
    std::vector<LeaveHandler> leave_handlers;
    std::vector<TickHandler> tick_handlers;
    std::map<std::string, LineHandler> commands;
    LineHandler text_handler;
    std::function<bool()> busy;

    void sendRaw(sockaddr_in address, uint8_t type,
                 const std::string& payload,
                 uint32_t sequence = 0, uint32_t ack = 0);
    void discover();
    void sendHeartbeats();
    void removeDeadPeers();
    void handlePacket();
    void handlePeerList(const std::string& payload,
                        const sockaddr_in& from);
    void sendPeerList(const sockaddr_in& to, uint64_t skip_id);
    void handleLine(const std::string& line);
};

#endif
