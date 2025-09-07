#include "ConnectionHandler.h"
#include <iostream>

ConnectionHandler::ConnectionHandler(const std::string &host, short port)
    : host(host), port(port), socket(nullptr), ioContext(), connected(false) {}

ConnectionHandler::~ConnectionHandler()
{
    close();
}

bool ConnectionHandler::connect()
{
    try
    {
        if (socket)
        {
            if (socket->is_open())
            {
                socket->close(); // Close the existing socket
            }
            socket.reset(); // Reset the unique_ptr
        }

        boost::asio::ip::tcp::resolver resolver(ioContext);
        auto endpoints = resolver.resolve(host, std::to_string(port));

        socket = std::unique_ptr<boost::asio::ip::tcp::socket>(new boost::asio::ip::tcp::socket(ioContext));
        boost::asio::connect(*socket, endpoints);

        connected.store(true);
        return true;
    }
    catch (const std::exception &e)
    {
        std::cerr << "[Error] Failed to connect: " << e.what() << std::endl;
        return false;
    }
}

void ConnectionHandler::close()
{
    if (socket && socket->is_open())
    {
        try
        {
            socket->shutdown(boost::asio::ip::tcp::socket::shutdown_both);
            socket->close();
        }
        catch (const std::exception &e)
        {
            std::cerr << "[Error] Failed to close connection: " << e.what() << std::endl;
        }
    }
    socket.reset(); // Release the socket resource
    connected.store(false);
}

bool ConnectionHandler::isConnected() const
{
    return connected.load();
}

bool ConnectionHandler::sendFrameAscii(const std::string &frame, char delimiter)
{
    if (!socket || !socket->is_open())
    {
        return false;
    }

    try
    {
        // Append the delimiter to the frame
        std::string finalFrame = frame + delimiter;

        // Send the frame
        boost::system::error_code error;
        boost::asio::write(*socket, boost::asio::buffer(finalFrame), error);
        return !error;
    }
    catch (const std::exception &e)
    {
        std::cerr << "Error in sendFrameAscii: " << e.what() << std::endl;
        return false;
    }
}

bool ConnectionHandler::getFrameAscii(std::string &frame, char delimiter)
{
    if (!socket || !socket->is_open())
    {
        std::cerr << "[Error] Socket not connected" << std::endl;
        return false;
    }

    try
    {
        frame.clear();
        char ch;

        // Read character by character until delimiter
        while (true)
        {
            boost::system::error_code error;
            size_t len = socket->read_some(boost::asio::buffer(&ch, 1), error);

            if (error)
            {
                if (error != boost::asio::error::eof)
                {
                    std::cerr << "[Error] Read error: " << error.message() << std::endl;
                }
                return false;
            }

            if (len != 1)
            {
                continue;
            }

            if (ch == delimiter)
            {
                break;
            }

            frame.append(1, ch);
        }

        return true;
    }
    catch (const std::exception &e)
    {
        std::cerr << "[Error] Exception in getFrameAscii: " << e.what() << std::endl;
        return false;
    }
}