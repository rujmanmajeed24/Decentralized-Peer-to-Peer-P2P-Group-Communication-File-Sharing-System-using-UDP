CXX ?= g++
CXXFLAGS = -std=c++17 -Wall -pthread

# main.cpp is not included: it belongs to Member A's two-peer program
SOURCES = app.cpp node.cpp chat.cpp protocol.cpp network.cpp reliability.cpp \
          files.cpp storage.cpp transfer.cpp download.cpp fileutil.cpp
HEADERS = node.h chat.h protocol.h network.h reliability.h files.h fileutil.h
OBJECTS = $(SOURCES:.cpp=.o)

p2p: $(OBJECTS)
	$(CXX) $(CXXFLAGS) $(OBJECTS) -o p2p

# every .cpp is compiled on its own, so after a change only that file is
# compiled again
%.o: %.cpp $(HEADERS)
	$(CXX) $(CXXFLAGS) -c $< -o $@

clean:
	rm -f p2p *.o