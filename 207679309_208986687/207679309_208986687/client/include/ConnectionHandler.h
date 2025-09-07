// ConnectionHandler.h
#pragma once

#include <string>
#include <memory>
#include <atomic>
#include <boost/asio.hpp>

class ConnectionHandler
{
public:
    ConnectionHandler(const std::string &host, short port);
    ~ConnectionHandler();

    bool connect();
    void close();

    bool isConnected() const;

    bool sendFrameAscii(const std::string &frame, char delimiter);
    bool getFrameAscii(std::string &frame, char delimiter);

private:
    std::string host;
    short port;
    std::unique_ptr<boost::asio::ip::tcp::socket> socket;
    boost::asio::io_context ioContext;
    std::atomic<bool> connected;
};