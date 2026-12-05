#include "node.h"
#include "chat.h"

#include <cstdlib>

int main(int argc, char* argv[])
{
    if (argc < 3 || argc > 4)
    {
        std::cout << "Usage: ./p2p <port " << FIRST_PORT << "-" << LAST_PORT
                  << "> <name> [discovery address]\n"
                  << "  Several computers: ./p2p 5001 Ali\n"
                  << "  One computer:      ./p2p 5001 Ali 127.0.0.1"
                  << std::endl;
        return 1;
    }

    int port = atoi(argv[1]);
    if (port < FIRST_PORT || port > LAST_PORT)
    {
        std::cout << "Port must be from " << FIRST_PORT << " to "
                  << LAST_PORT << std::endl;
        return 1;
    }

    Node node(argv[2], argc == 4 ? argv[3] : "255.255.255.255");
    if (!node.start(port)) return 1;

    Chat chat(node);

    // Member C: create your file module here, for example
    // Files files(node);

    node.run();
    return 0;
}
