// KeyboardThread.h
#pragma once

#include <atomic>
#include <memory>
#include <string>
#include <mutex>
#include <queue>
#include <sstream>

// Forward declarations
class ConnectionHandler;
class StompProtocol;

class KeyboardThread
{
public:
    KeyboardThread(std::atomic<bool> *_connected,
                   std::atomic<bool> *_terminate,
                   StompProtocol *_protocol);

    ~KeyboardThread();

    // Delete copy constructor and assignment operator to prevent copying
    KeyboardThread(const KeyboardThread &) = delete;
    KeyboardThread &operator=(const KeyboardThread &) = delete;

    void run();

    ConnectionHandler *getConnectionHandler();

private:
    // Command queue and its mutex
    std::queue<std::string> commandQueue;
    std::mutex queueMutex;

    // Synchronization mutex for connectionHandler
    std::mutex connectionMutex;

    // Shared state pointers
    std::atomic<bool> *connected;
    std::atomic<bool> *terminate;

    // Protocol and connection handler
    StompProtocol *protocol;
    std::unique_ptr<ConnectionHandler> connectionHandler;

    // Current user credentials
    std::string currentUser;
    std::string currentPassword;

    void processCommand(const std::string &cmd);

    void handleLogin(std::stringstream &ss);

    void handleJoin(std::stringstream &ss);

    void handleExit(std::stringstream &ss);

    void cleanupResources();

    void handleReport(std::stringstream &ss);

    void handleLogout(std::stringstream &ss);

    void handleSummary(std::stringstream &ss);
};