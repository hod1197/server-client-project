CXX = g++
CXXFLAGS = -Wall -Weffc++ -g -std=c++11 -Iinclude
LDFLAGS = -lboost_system -lpthread
SRC = src/ConnectionHandler.cpp src/StompClient.cpp src/event.cpp src/StompProtocol.cpp src/KeyboardThread.cpp
OBJ = bin/ConnectionHandler.o bin/StompClient.o bin/event.o bin/StompProtocol.o bin/KeyboardThread.o
EXEC = bin/StompEMIClient

all: $(EXEC)
	rm -f bin/*.o

bin/%.o: src/%.cpp
	$(CXX) $(CXXFLAGS) -o $@ -c $<

$(EXEC): $(OBJ)
	$(CXX) -o $@ $^ $(LDFLAGS)

clean:
	rm -f bin/*