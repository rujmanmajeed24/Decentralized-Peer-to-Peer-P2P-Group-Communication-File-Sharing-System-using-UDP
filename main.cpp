#include <iostream>
#include <string>
#include <thread>
#include <cstdlib>
#include <unistd.h>

#include "network.h"
#include "reliability.h"

using namespace std;

int main(int argc, char* argv[])
{
    if (argc != 3)
    {
        cout << "Usage: ./peer <local_port> <destination_port>" << endl;
        return 1;
    }

    int local_port = atoi(argv[1]);
    int destination_port = atoi(argv[2]);

    // Create UDP socket
    int sock = createSocket(local_port);

    if (sock < 0)
    {
        return 1;
    }

    // Create destination address
    sockaddr_in dest_addr = createAddress(destination_port);

    cout << "Peer running on port "
         << local_port << endl;

    // Receiving thread
    thread receiver([&]()
    {
        while (true)
        {
            PacketHeader header;
            string message;
            sockaddr_in sender_addr;

            if (receivePacket(sock, header, message, sender_addr))
            {
                handleIncomingPacket(
                    sock, header, message,
                    sender_addr, local_port
                );
            }
        }
    });

    // Sending loop
    uint32_t sequence = 0;

    while (true)
    {
        cout << "Enter message: ";

        string message;
        getline(cin, message);

        if (message == "exit")
        {
            break;
        }

        bool success = sendReliableMessage(
            sock, dest_addr, local_port,
            sequence, message
        );

        if (!success)
        {
            cout << "Stopping transmission because delivery failed."
                 << endl;
            break;
        }
    }

    close(sock);
    receiver.detach();

    return 0;
}