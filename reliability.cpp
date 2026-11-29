#include "reliability.h"

// Variables for ACK and retransmission
mutex ack_mutex;
condition_variable ack_cv;

bool ack_received = false;
uint32_t expected_ack = 0;

// Variables for duplicate detection and ordering
map<uint32_t, string> received_messages;
uint32_t next_expected_sequence = 0;


// Send ACK
void sendACK(int sock, sockaddr_in sender_addr,
             uint64_t sender_id, uint32_t sequence)
{
    PacketHeader header;

    header.magic = 0x5047;
    header.version = 1;
    header.type = 7;
    header.flags = 0;
    header.header_length = 32;
    header.sender_id = sender_id;
    header.session_id = 0;
    header.sequence_no = 0;
    header.ack_no = sequence;
    header.payload_length = 0;

    vector<unsigned char> packet = encodePacket(header, "");

    sendPacket(sock, sender_addr, packet);
}


// Handle incoming packets
void handleIncomingPacket(int sock, PacketHeader header,
                          string message, sockaddr_in sender_addr,
                          int local_port)
{
    // CHAT packet
    if (header.type == 6)
    {
        if (header.sequence_no >= next_expected_sequence)
        {
            if (received_messages.find(header.sequence_no) ==
                received_messages.end())
            {
                received_messages[header.sequence_no] = message;
            }
            else
            {
                cout << "\nDuplicate packet detected!" << endl;
            }

            // Display messages in correct order
            while (received_messages.find(next_expected_sequence) !=
                   received_messages.end())
            {
                cout << "\nReceived from Peer "
                     << header.sender_id << ": "
                     << received_messages[next_expected_sequence]
                     << endl;

                received_messages.erase(next_expected_sequence);
                next_expected_sequence++;
            }
        }
        else
        {
            cout << "\nDuplicate or already delivered packet detected!"
                 << endl;
        }

        // Always ACK, including duplicates
        sendACK(sock, sender_addr, local_port, header.sequence_no);

        cout << "ACK sent for sequence number: "
             << header.sequence_no << endl;
    }

    // ACK packet
    else if (header.type == 7)
    {
        cout << "\nACK received for sequence number: "
             << header.ack_no << endl;

        {
            lock_guard<mutex> lock(ack_mutex);

            if (header.ack_no == expected_ack)
            {
                ack_received = true;
            }
        }

        ack_cv.notify_one();
    }

    cout << "Enter message: ";
    cout.flush();
}


// Send a message reliably using Stop-and-Wait
bool sendReliableMessage(int sock, sockaddr_in dest_addr,
                         uint64_t sender_id, uint32_t& sequence,
                         string message)
{
    PacketHeader header;

    header.magic = 0x5047;
    header.version = 1;
    header.type = 6;
    header.flags = 0;
    header.header_length = 32;
    header.sender_id = sender_id;
    header.session_id = 0;
    header.sequence_no = sequence;
    header.ack_no = 0;
    header.payload_length = 0;

    vector<unsigned char> packet = encodePacket(header, message);

    bool acknowledged = false;
    int retries = 0;
    int max_retries = 5;

    while (!acknowledged && retries <= max_retries)
    {
        {
            lock_guard<mutex> lock(ack_mutex);

            expected_ack = sequence;
            ack_received = false;
        }

        sendPacket(sock, dest_addr, packet);

        cout << "Packet sent! Sequence number: "
             << sequence << endl;

        unique_lock<mutex> lock(ack_mutex);

        bool received = ack_cv.wait_for(
            lock,
            chrono::seconds(2),
            [] { return ack_received; }
        );

        if (received)
        {
            acknowledged = true;
            cout << "Message successfully acknowledged!" << endl;
        }
        else
        {
            retries++;

            if (retries <= max_retries)
            {
                cout << "ACK not received. Retransmitting... Attempt "
                     << retries << endl;
            }
            else
            {
                cout << "Maximum retries reached. Message delivery failed."
                     << endl;
            }
        }
    }

    if (acknowledged)
    {
        sequence++;
        return true;
    }

    return false;
}