CXX ?= g++
CXXFLAGS = -std=c++17 -Wall -pthread

# main.cpp is not included: it belongs to Member A's two-peer program
SOURCES = app.cpp node.cpp chat.cpp protocol.cpp network.cpp reliability.cpp
HEADERS = node.h chat.h protocol.h network.h reliability.h

p2p: $(SOURCES) $(HEADERS)
	$(CXX) $(CXXFLAGS) $(SOURCES) -o p2p

clean:
	rm -f p2p
