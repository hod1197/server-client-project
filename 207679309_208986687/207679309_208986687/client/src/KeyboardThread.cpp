#include "KeyboardThread.h"
#include "ConnectionHandler.h"
#include "StompProtocol.h"
#include <iostream>
#include <thread>
#include <stdexcept>
#include <fstream>
#include <condition_variable>

KeyboardThread::KeyboardThread(std::atomic<bool> *_connected,
                               std::atomic<bool> *_terminate,
                               StompProtocol *_protocol)
    : commandQueue(),
      queueMutex(),
      connectionMutex(),
      connected(_connected),
      terminate(_terminate),
      protocol(_protocol),
      connectionHandler(nullptr),
      currentUser(""),
      currentPassword("") {}

KeyboardThread::~KeyboardThread()
{
    // Ensure that the connection is closed upon destruction
    if (connectionHandler && connectionHandler->isConnected())
    {
        connectionHandler->close();
    }
}

ConnectionHandler *KeyboardThread::getConnectionHandler()
{
    std::lock_guard<std::mutex> lock(connectionMutex);
    return connectionHandler.get();
}

void KeyboardThread::handleLogin(std::stringstream &ss)
{
    if (connected->load())
    {
        std::cerr << "The client is already logged in, log out before trying again" << std::endl;
        return;
    }

    std::string host_port, username, password, extraArg;
    if (!(ss >> host_port >> username >> password) || ss >> extraArg)
    {
        std::cerr << "Usage: login <host:port> <username> <password>" << std::endl;
        return;
    }

    // Check for empty host:port or if it starts with colon
    if (host_port.empty() || host_port == ":" || host_port[0] == ':')
    {
        std::cerr << "host:port are illegal" << std::endl;
        return;
    }

    size_t colonPos = host_port.find(':');
    if (colonPos == std::string::npos ||       // No colon found
        colonPos == host_port.length() - 1 ||  // Colon is the last character
        host_port.substr(0, colonPos).empty()) // Empty host part
    {
        std::cerr << "host:port are illegal" << std::endl;
        return;
    }

    try
    {
        std::string host = host_port.substr(0, colonPos);
        std::string portStr = host_port.substr(colonPos + 1);

        // Check if port string is empty or contains non-numeric characters
        if (portStr.empty() || !std::all_of(portStr.begin(), portStr.end(), ::isdigit))
        {
            std::cerr << "host:port are illegal" << std::endl;
            return;
        }

        short port = static_cast<short>(std::stoi(portStr));

        {
            std::lock_guard<std::mutex> lock(connectionMutex);
            connectionHandler.reset(new ConnectionHandler(host, port));
            if (!connectionHandler->connect())
            {
                throw std::runtime_error("Could not connect to server");
            }

            std::string frame = protocol->buildConnectFrame(username, password);
            if (!connectionHandler->sendFrameAscii(frame, '\0'))
            {
                throw std::runtime_error("Failed to send login frame");
            }

            protocol->startReceiving(connectionHandler.get(), *connected);
            connected->store(true);
        }

        currentUser = username;
    }
    catch (const std::exception &e)
    {
        std::cerr << "Login failed: " << e.what() << std::endl;
        cleanupResources();
    }
}

void KeyboardThread::cleanupResources()
{
    connected->store(false);
    {
        std::lock_guard<std::mutex> lock(connectionMutex);
        if (connectionHandler)
        {
            connectionHandler->close();
        }
        connectionHandler.reset();
    }
    protocol->stopReceiving(); // Stop receiving thread if it was started
}

void KeyboardThread::handleJoin(std::stringstream &ss)
{
    if (!connected->load())
    {
        std::cerr << "Not connected to server. Try reconnecting first" << std::endl;
        return;
    }

    std::string channel, extraArg;
    if (!(ss >> channel) || ss >> extraArg)
    {
        std::cerr << "Usage: join <channel name>" << std::endl;
        return;
    }

    try
    {
        std::string frame = protocol->buildSubscribeFrame(channel);

        // Send subscription frame
        {
            std::lock_guard<std::mutex> lock(connectionMutex);
            if (connectionHandler)
            {
                connectionHandler->sendFrameAscii(frame, '\0');
            }
        }

        // Wait for subscription confirmation
        protocol->waitForSubscription();

        std::cout << "Joined channel " << channel << std::endl;
    }
    catch (const std::exception &e)
    {
        std::cerr << "[ERROR] Exception in handleJoin: " << e.what() << std::endl;
    }
}

void KeyboardThread::handleExit(std::stringstream &ss)
{
    if (!connected->load())
    {
        std::cerr << "Not connected to server. Try reconnecting first" << std::endl;
        return;
    }

    std::string channel;
    if (!(ss >> channel))
    {
        std::cerr << "Usage: exit <channel name>" << std::endl;
        return;
    }

    try
    {
        int subscriptionId = protocol->getSubscriptionId(channel);
        if (subscriptionId == -1)
        {
            std::cerr << "You were not subscribed to channel: " << channel << std::endl;
            return;
        }

        std::string frame = protocol->buildUnsubscribeFrame(subscriptionId);

        {
            std::lock_guard<std::mutex> lock(connectionMutex);
            if (connectionHandler && connectionHandler->sendFrameAscii(frame, '\0'))
            {
                // First remove subscription locally, then server will handle its side
                protocol->removeSubscription(channel);
                std::cout << "Exited channel " << channel << std::endl;
            }
            else
            {
                std::cerr << "[ERROR] Failed to send UNSUBSCRIBE frame" << std::endl;
            }
        }
    }
    catch (const std::exception &e)
    {
        std::cerr << "[ERROR] Exception in handleExit: " << e.what() << std::endl;
    }
}

void KeyboardThread::handleReport(std::stringstream &ss)
{
    std::string jsonPath, extraArg;
    if (!(ss >> jsonPath) || ss >> extraArg)
    {
        std::cerr << "Usage: report <path to report json>" << std::endl;
        return;
    }

    try
    {
        // Parse events from the JSON file
        names_and_events parsedData = ::parseEventsFile(jsonPath);
        std::string channelName = parsedData.channel_name;

        if (protocol->getSubscriptionId(channelName) == -1)
        {
            std::cerr << "[ERROR] Not subscribed to channel: " << channelName << std::endl;
            return;
        }

        for (auto &event : parsedData.events)
        {
            event.setEventOwnerUser(currentUser); // Assign the logged-in user to the event

            std::string frame = protocol->buildSendFrame(channelName, event);
            {
                std::lock_guard<std::mutex> lock(connectionMutex);
                if (connectionHandler->sendFrameAscii(frame, '\0'))
                {
                    protocol->storeEvent(channelName, currentUser, event);
                }
                else
                {
                    std::cerr << "[ERROR] Failed to send event frame" << std::endl;
                }
            }
        }
    }
    catch (const std::exception &e)
    {
        std::cerr << "[ERROR] Exception in handleReport: " << e.what() << std::endl;
    }
}

void KeyboardThread::handleLogout(std::stringstream &ss)
{
    if (!connected->load())
    {
        std::cerr << "Not logged in" << std::endl;
        return;
    }

    try
    {
        std::string frame = protocol->buildDisconnectFrame();
        bool success = false;
        {
            std::lock_guard<std::mutex> lock(connectionMutex);
            if (connectionHandler)
            {
                success = connectionHandler->sendFrameAscii(frame, '\0');
            }
        }

        if (success)
        {
            terminate->store(true);
            protocol->stopReceiving(); // Ensure the receiving thread stops
            {
                std::lock_guard<std::mutex> lock(connectionMutex);
                if (connectionHandler)
                {
                    connectionHandler->close();
                }
                connectionHandler.reset(); // Release the connection handler
            }
            connected->store(false);
            std::cout << "Logged out successfully" << std::endl;
        }
        else
        {
            std::cerr << "Failed to send DISCONNECT frame" << std::endl;
        }
    }
    catch (const std::exception &e)
    {
        std::cerr << "Error during logout: " << e.what() << std::endl;
    }
}

void KeyboardThread::handleSummary(std::stringstream &ss)
{
    std::string channel, user, outputFile, extraArg;
    if (!(ss >> channel >> user >> outputFile) || ss >> extraArg)
    {
        std::cerr << "Usage: summary <channel_name> <user> <name of output file (add .txt)>" << std::endl;
        return;
    }

    bool success = protocol->generateSummary(channel, user, outputFile);
    if (success)
    {
        std::cout << "Summary written to " << outputFile << std::endl;
    }
    else
    {
        std::cerr << "Failed to generate summary" << std::endl;
    }
}

void KeyboardThread::processCommand(const std::string &cmd)
{
    std::stringstream ss(cmd);
    std::string command;
    ss >> command;

    if (command == "login")
    {
        handleLogin(ss);
    }
    else if (command == "join")
    {
        handleJoin(ss);
    }
    else if (command == "report")
    {
        handleReport(ss);
    }
    else if (command == "logout")
    {
        handleLogout(ss);
    }
    else if (command == "summary")
    {
        handleSummary(ss);
    }
    else if (command == "exit")
    {
        handleExit(ss);
    }
    else
    {
        std::cerr << "Unknown command: " << command << std::endl;
    }
}

void KeyboardThread::run()
{
    while (!terminate->load())
    {
        std::string line;
        std::getline(std::cin, line);

        if (!line.empty())
        {
            std::lock_guard<std::mutex> lock(queueMutex);
            commandQueue.push(line);
        }

        // Process commands from the queue
        while (!commandQueue.empty())
        {
            std::lock_guard<std::mutex> lock(queueMutex);
            std::string cmd = commandQueue.front();
            commandQueue.pop();
            processCommand(cmd);
        }

        // Yield to allow other threads to run
        std::this_thread::yield();
    }
}