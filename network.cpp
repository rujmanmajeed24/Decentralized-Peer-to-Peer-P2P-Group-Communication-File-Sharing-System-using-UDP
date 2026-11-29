#include "network.h"
#include <cstring>
#include <unistd.h>

// Create and bind UDP socket
int createSocket(int local_port)
{
    int sock = socket(AF_INET, SOCK_DGRAM, 0);

    if (sock < 0)
    {
        cout << "Socket creation failed!" << endl;
        return -1;
    }

    sockaddr_in local_addr;
    memset(&local_addr, 0, sizeof(local_addr));

    local_addr.sin_family = AF_INET;
    local_addr.sin_port = htons(local_port);
    local_addr.sin_addr.s_addr = INADDR_ANY;

    if (::bind(sock, (sockaddr*)&local_addr,
               sizeof(local_addr)) < 0)
    {
        cout << "Bind failed!" << endl;
        close(sock);
        return -1;
    }

    return sock;
}

// Create destination address
sockaddr_in createAddress(int port)
{
    sockaddr_in address;
    memset(&address, 0, sizeof(address));

    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = inet_addr("127.0.0.1");

    return address;
}

// Send UDP packet
void sendPacket(int sock, sockaddr_in address,
                vector<unsigned char>& packet)
{
    sendto(sock, packet.data(), packet.size(), 0,
           (sockaddr*)&address, sizeof(address));
}

// Receive and decode UDP packet
bool receivePacket(int sock, PacketHeader& header,
                   string& message, sockaddr_in& sender_addr)
{
    unsigned char buffer[1200];

    socklen_t sender_len = sizeof(sender_addr);

    int bytes_received = recvfrom(
        sock, buffer, sizeof(buffer), 0,
        (sockaddr*)&sender_addr, &sender_len
    );

    if (bytes_received <= 0)
    {
        return false;
    }

    return decodePacket(buffer, bytes_received, header, message);
}