#include "StompProtocol.h"
#include "json.hpp"
#include "ConnectionHandler.h"
#include "event.h"
#include <fstream>
#include <sstream>
#include <iostream>
#include <stdexcept>
#include <ctime>
#include <condition_variable>
#include <atomic>
#include <mutex>
#include <algorithm>
#include <iomanip>

using json = nlohmann::json;

// Constructor
StompProtocol::StompProtocol()
    : receiptIdCounter(0),
      channelToSubId(),
      subscriptionCounter(0),
      receiverThread(),
      shouldTerminateFlag(false),
      cv(),
      cvMutex(),
      subscriptionConfirmed(false),
      channelUserEvents(),
      eventsMutex() {}

// Destructor
StompProtocol::~StompProtocol()
{
    if (receiverThread.joinable())
    {
        receiverThread.join();
    }
}

//
// Frame construction methods
//

// Builds a CONNECT frame
std::string StompProtocol::buildConnectFrame(const std::string &username, const std::string &password)
{
    std::string frame = "CONNECT\n"
                        "accept-version:1.2\n"
                        "host:stomp.cs.bgu.ac.il\n"
                        "login:" +
                        username + "\n"
                                   "passcode:" +
                        password + "\n"
                                   "\n";

    return frame;
}

// Builds the SUBSCRIBE frame for a specific channel
std::string StompProtocol::buildSubscribeFrame(const std::string &channel)
{
    // Always generate a new, incremental subscription ID
    int subId = ++subscriptionCounter;

    // Store the new subscription ID for this channel
    channelToSubId[channel] = subId;

    std::string frame = "SUBSCRIBE\n"
                        "destination:" +
                        channel + "\n"
                                  "id:" +
                        std::to_string(subId) + "\n"
                                                "receipt:" +
                        generateUniqueReceiptId() + "\n\n";

    return frame;
}

// Builds an UNSUBSCRIBE frame for a specific channel
std::string StompProtocol::buildUnsubscribeFrame(int subscriptionId)
{
    return "UNSUBSCRIBE\nid:" + std::to_string(subscriptionId) + "\n\n\0";
}

// Removes an existing subscription for the user
void StompProtocol::removeSubscription(const std::string &channel)
{
    auto it = channelToSubId.find(channel);
    if (it != channelToSubId.end())
    {
        channelToSubId.erase(it);
    }
}

// Builds a SEND frame to send an event to a specific channel
std::string StompProtocol::buildSendFrame(const std::string &channel, const Event &event)
{
    // Build the frame body
    std::ostringstream bodyStream;
    bodyStream << "user:" << event.getEventOwnerUser() << "\n"
               << "city:" << event.get_city() << "\n"
               << "event name:" << event.get_name() << "\n"
               << "date time:" << event.get_date_time() << "\n"
               << "general information:\n";

    for (const auto &pair : event.get_general_information())
    {
        bodyStream << pair.first << ":" << pair.second << "\n";
    }

    bodyStream << "description:\n"
               << event.get_description();
    std::string body = bodyStream.str();

    // Construct the full SEND frame
    std::ostringstream frameStream;
    frameStream << "SEND\n"
                << "destination:/" << channel << "\n" // Add leading slash for destination
                << "content-type:text/plain\n"
                << "content-length:" << body.length() << "\n"
                << "\n" // Empty line before body
                << body;

    std::string frame = frameStream.str();

    return frame;
}

// Builds a DISCONNECT frame
std::string StompProtocol::buildDisconnectFrame()
{
    return "DISCONNECT\n"
           "receipt:" +
           generateUniqueReceiptId() + "\n\n";
}

// Normalizes the channel name (e.g., converts to lowercase. I kept this after struggling with slash handling)
std::string StompProtocol::normalizeChannel(const std::string &channel) const
{
    // Normalize channel name (e.g., lowercase or remove trailing spaces)
    std::string normalized = channel;
    std::transform(normalized.begin(), normalized.end(), normalized.begin(), ::tolower);
    return normalized;
}

// Converts epoch to string format
std::string epoch_to_date(int timestamp)
{
    time_t time_stamp = static_cast<time_t>(timestamp);
    std::tm *tm = std::localtime(&time_stamp);
    if (!tm)
    {
        return "Invalid date";
    }

    char buffer[20];
    std::strftime(buffer, sizeof(buffer), "%d/%m/%y %H:%M", tm);
    return std::string(buffer);
}

// Generates a summary for a user and writes it to an output file
bool StompProtocol::generateSummary(const std::string &channel, const std::string &user, const std::string &outputFile)
{
    try
    {
        std::ofstream outFile(outputFile);
        if (!outFile.is_open())
        {
            std::cerr << "[Error] Unable to open file for writing: " << outputFile << std::endl;
            return false;
        }

        // Get events for this channel and user
        std::vector<Event> userEvents = getEvents(channel, user);

        // Write channel header
        outFile << "Channel " << channel << std::endl;

        // Calculate stats
        int totalReports = userEvents.size();
        int activeCount = 0;
        int forcesArrivalCount = 0;

        for (const Event &event : userEvents)
        {
            const auto &info = event.get_general_information();
            if (info.find("active") != info.end() && info.at("active") == "true")
            {
                activeCount++;
            }
            if (info.find("forces_arrival_at_scene") != info.end() && info.at("forces_arrival_at_scene") == "true")
            {
                forcesArrivalCount++;
            }
        }

        // Write stats
        outFile << "Stats:" << std::endl;
        outFile << "Total: " << totalReports << std::endl;
        outFile << "active: " << activeCount << std::endl;
        outFile << "forces arrival at scene: " << forcesArrivalCount << std::endl;

        // Sort events
        std::sort(userEvents.begin(), userEvents.end(), [](const Event &a, const Event &b)
                  {
            if (a.get_date_time() != b.get_date_time()) {
                return a.get_date_time() < b.get_date_time();
            }
            return a.get_name() < b.get_name(); });

        // Write events
        outFile << "Event Reports:" << std::endl;
        for (size_t i = 0; i < userEvents.size(); i++)
        {
            const Event &event = userEvents[i];
            outFile << "Report_" << (i + 1) << ":" << std::endl;
            outFile << "city: " << event.get_city() << std::endl;
            outFile << "date time: " << epoch_to_date(event.get_date_time()) << std::endl;
            outFile << "event name: " << event.get_name() << std::endl;

            std::string desc = event.get_description();
            std::string summary = desc.substr(0, std::min(size_t(27), desc.length()));
            if (desc.length() > 27)
            {
                summary += "...";
            }
            outFile << "summary: " << summary << std::endl;
        }

        outFile.close();
        return true;
    }
    catch (const std::exception &e)
    {
        std::cerr << "[Error] Exception in generateSummary: " << e.what() << std::endl;
        return false;
    }
}

//
// Server message handling
//

// Handles incoming server messages based on their command type
void StompProtocol::handleServerMessage(const std::string &message, std::atomic<bool> &connectedFlag)
{
    std::istringstream iss(message);
    std::string command;
    std::getline(iss, command);
    command = command.substr(0, command.find('\r'));

    if (command == "CONNECTED")
    {
        connectedFlag.store(true);
        std::cout << "Login successful" << std::endl;
    }
    else if (command == "MESSAGE")
    {
        handleMessageFrame(message);
    }
    else if (command == "RECEIPT")
    {
        handleReceipt(iss);
    }
    else if (command == "ERROR")
    {
        std::string errorMessage;
        std::string fullMessage;
        std::string line;
        std::map<std::string, std::string> headers;

        // Parse headers
        while (std::getline(iss, line) && !line.empty() && line != "\r")
        {
            size_t colonPos = line.find(':');
            if (colonPos != std::string::npos)
            {
                std::string key = line.substr(0, colonPos);
                std::string value = line.substr(colonPos + 1);
                headers[key] = value;
            }
        }

        // Capture the entire error message body
        std::string body;
        while (std::getline(iss, line))
        {
            body += line + "\n";
        }

        // Extract specific error message
        if (!headers.empty())
        {
            errorMessage = headers.count("message") ? headers["message"] : "Unknown error";
        }

        // Detailed error handling
        if (errorMessage.find("channel doesn't exist") != std::string::npos ||
            errorMessage.find("not subscribed") != std::string::npos)
        {
            std::cerr << "Channel subscription issue detected." << std::endl;
        }

        connectedFlag.store(false);
        std::cout << "Server Error: " << errorMessage << std::endl;
    }
    else
    {
        std::cerr << "Unknown server message type: " << command << std::endl;
    }
}

// Handles RECEIPT frames from the server
void StompProtocol::handleReceipt(std::istream &iss)
{
    std::string line;
    std::string receiptId;

    // Parse receipt ID
    while (std::getline(iss, line) && line != "\r")
    {
        if (line.find("receipt-id:") == 0)
        {
            receiptId = line.substr(11); // Extract receipt ID
        }
    }

    if (!receiptId.empty())
    {
        notifySubscriptionConfirmed();
    }
}

// Handles MESSAGE frames from the server
void StompProtocol::handleMessageFrame(const std::string &message)
{
    try
    {
        std::istringstream iss(message);
        std::string command;
        std::getline(iss, command);
        if (!command.empty() && command.back() == '\r')
        {
            command.pop_back();
        }

        // Parse headers
        std::map<std::string, std::string> headers;
        std::string line;
        while (std::getline(iss, line))
        {
            if (line.empty() || line == "\r")
            {
                break;
            }
            if (!line.empty() && line.back() == '\r')
            {
                line.pop_back();
            }

            size_t delimiter = line.find(':');
            if (delimiter != std::string::npos)
            {
                std::string key = line.substr(0, delimiter);
                std::string value = line.substr(delimiter + 1);
                value.erase(0, value.find_first_not_of(" "));
                headers[key] = value;
            }
        }

        // Read the body
        std::string body;
        std::getline(iss, body, '\0');

        if (!headers.count("destination"))
        {
            std::cerr << "[ERROR] Message frame missing destination header" << std::endl;
            return;
        }

        std::string destination = headers["destination"];
        if (!destination.empty() && destination[0] == '/')
        {
            destination = destination.substr(1);
        }

        Event event(body);

        // Extract and set user
        if (headers.count("user"))
        {
            event.setEventOwnerUser(headers["user"]);
        }

        std::string user = event.getEventOwnerUser();
        if (!user.empty())
        {
            storeEvent(destination, user, event);
        }
        else
        {
            std::cerr << "[ERROR] User is empty for the event: " << event.get_name() << std::endl;
        }
    }
    catch (const std::exception &e)
    {
        std::cerr << "[ERROR] Exception in handleMessageFrame: " << e.what() << std::endl;
    }
}

// Handles ERROR frames from the server
void StompProtocol::handleServerError(const std::string &message, std::istream &iss, std::atomic<bool> &connectedFlag)
{
    std::cerr << "[ERROR] Server reported an error: " << message << std::endl;
    std::string line;
    while (std::getline(iss, line))
    {
        std::cerr << line << std::endl;
    }
    connectedFlag.store(false);
}

std::string StompProtocol::generateUniqueReceiptId()
{
    return std::to_string(++receiptIdCounter);
}

void StompProtocol::startReceiving(ConnectionHandler *connectionHandler, std::atomic<bool> &connectedFlag)
{
    // Ensure the previous thread is terminated if still active
    stopReceiving();

    shouldTerminateFlag.store(false);
    receiverThread = std::thread([this, connectionHandler, &connectedFlag]()
                                 {
        while (!shouldTerminateFlag.load()) {
            std::string frame;
            if (!connectionHandler->getFrameAscii(frame, '\0')) {
                if (connectedFlag.load()) {
                    break;  // Exit loop if connection is lost
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            }
            if (!frame.empty()) {
                handleServerMessage(frame, connectedFlag);
            }
        } });
}

void StompProtocol::stopReceiving()
{
    shouldTerminateFlag.store(true);
    if (receiverThread.joinable())
    {
        receiverThread.join();
    }
}

void StompProtocol::receiveLoop(ConnectionHandler *connectionHandler, std::atomic<bool> &connectedFlag)
{
    while (connectedFlag.load())
    {
        std::string frame;
        if (connectionHandler->getFrameAscii(frame, '\0'))
        {
            handleServerMessage(frame, connectedFlag);
        }
        else
        {
            connectedFlag.store(false);
            break;
        }
    }
}

int StompProtocol::getSubscriptionId(const std::string &channel) const
{
    auto it = channelToSubId.find(channel);

    if (it != channelToSubId.end())
    {
        return it->second;
    }

    return -1;
}

void StompProtocol::storeEvent(const std::string &channel, const std::string &user, const Event &event)
{
    std::lock_guard<std::mutex> lock(eventsMutex);

    // Check for duplicate event
    auto &userEvents = channelUserEvents[channel][user];
    bool isDuplicate = false;

    for (const auto &existingEvent : userEvents)
    {
        if (existingEvent.get_name() == event.get_name() &&
            existingEvent.get_date_time() == event.get_date_time())
        {
            isDuplicate = true;
            break;
        }
    }

    if (!isDuplicate)
    {
        userEvents.push_back(event);

        // Sort events by date_time and then by name
        std::sort(userEvents.begin(), userEvents.end(),
                  [](const Event &a, const Event &b)
                  {
                      if (a.get_date_time() != b.get_date_time())
                          return a.get_date_time() < b.get_date_time();
                      return a.get_name() < b.get_name();
                  });
    }
}

std::vector<Event> StompProtocol::getEvents(const std::string &channel, const std::string &user)
{
    std::lock_guard<std::mutex> lock(eventsMutex);
    if (channelUserEvents.count(channel) > 0 && channelUserEvents[channel].count(user) > 0)
    {
        // Return a copy of the events vector
        return channelUserEvents[channel][user];
    }
    return std::vector<Event>();
}

void StompProtocol::waitForSubscription()
{
    std::unique_lock<std::mutex> lock(cvMutex);
    cv.wait(lock, [&]()
            { return subscriptionConfirmed.load(); });
}

void StompProtocol::notifySubscriptionConfirmed()
{
    {
        std::lock_guard<std::mutex> lock(cvMutex);
        subscriptionConfirmed.store(true);
    }
    cv.notify_one();
}