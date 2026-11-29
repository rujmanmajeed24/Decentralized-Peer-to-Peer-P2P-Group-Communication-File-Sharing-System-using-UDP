#ifndef RELIABILITY_H
#define RELIABILITY_H

#include "network.h"

#include <mutex>
#include <condition_variable>
#include <chrono>
#include <map>

using namespace std;

void sendACK(int sock, sockaddr_in sender_addr,
             uint64_t sender_id, uint32_t sequence);

void handleIncomingPacket(int sock, PacketHeader header,
                          string message, sockaddr_in sender_addr,
                          int local_port);

bool sendReliableMessage(int sock, sockaddr_in dest_addr,
                         uint64_t sender_id, uint32_t& sequence,
                         string message);

#endif