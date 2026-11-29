#ifndef NETWORK_H
#define NETWORK_H

#include <iostream>
#include <string>
#include <vector>
#include <arpa/inet.h>
#include <sys/socket.h>

#include "protocol.h"

using namespace std;

int createSocket(int local_port);

sockaddr_in createAddress(int port);

void sendPacket(int sock, sockaddr_in address,
                vector<unsigned char>& packet);

bool receivePacket(int sock, PacketHeader& header,
                   string& message, sockaddr_in& sender_addr);

#endif