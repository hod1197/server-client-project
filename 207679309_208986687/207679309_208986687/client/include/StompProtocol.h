#pragma once

#include "event.h"
#include <string>
#include <vector>
#include <map>
#include <set>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <thread>

// Forward declaration
class ConnectionHandler;

class StompProtocol
{
private:
    // Struct for comparing events
    struct EventCompare
    {
        bool operator()(const Event &a, const Event &b) const
        {
            if (a.get_date_time() != b.get_date_time())
                return a.get_date_time() < b.get_date_time();
            return a.get_name() < b.get_name();
        }
    };

    int receiptIdCounter;
    std::map<std::string, int> channelToSubId;
    int subscriptionCounter;
    std::thread receiverThread;
    std::atomic<bool> shouldTerminateFlag;
    std::condition_variable cv;
    std::mutex cvMutex;
    std::atomic<bool> subscriptionConfirmed;

    // Modified to use set with EventCompare
    std::map<std::string, std::map<std::string, std::vector<Event>>> channelUserEvents;
    std::mutex eventsMutex;

    std::string generateUniqueReceiptId();
    void handleServerMessage(const std::string &message, std::atomic<bool> &connectedFlag);
    void handleMessageFrame(const std::string &message);
    void handleReceipt(std::istream &stream);
    void handleServerError(const std::string &message, std::istream &stream, std::atomic<bool> &connectedFlag);
    std::string normalizeChannel(const std::string &channel) const;

public:
    StompProtocol();
    ~StompProtocol();

    std::string buildConnectFrame(const std::string &username, const std::string &password);
    std::string buildSubscribeFrame(const std::string &channel);
    std::string buildUnsubscribeFrame(int subscriptionId);
    void removeSubscription(const std::string &channel);
    std::string buildSendFrame(const std::string &channel, const Event &event);
    std::string buildDisconnectFrame();

    void startReceiving(ConnectionHandler *connectionHandler, std::atomic<bool> &connectedFlag);
    void stopReceiving();
    void receiveLoop(ConnectionHandler *connectionHandler, std::atomic<bool> &connectedFlag);

    int getSubscriptionId(const std::string &channel) const;
    void storeEvent(const std::string &channel, const std::string &user, const Event &event);
    std::vector<Event> getEvents(const std::string &channel, const std::string &user);

    void waitForSubscription();
    void notifySubscriptionConfirmed();

    // Add generateSummary declaration
    bool generateSummary(const std::string &channel, const std::string &user, const std::string &outputFile);
};