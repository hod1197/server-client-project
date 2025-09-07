#include "StompProtocol.h"
#include "KeyboardThread.h"
#include "ConnectionHandler.h"
#include <thread>
#include <atomic>
#include <iostream>

int main(int argc, char *argv[])
{
    if (argc != 1)
    {
        std::cerr << "Usage: StompEMIClient" << std::endl;
        return -1;
    }

    // Create thread-safe state management
    std::atomic<bool> connected(false);
    std::atomic<bool> shouldTerminate(false);

    // Initialize protocol and keyboard handler
    StompProtocol protocol;
    KeyboardThread keyboardHandler(&connected, &shouldTerminate, &protocol);

    // Start keyboard input thread
    std::thread keyboardThread(&KeyboardThread::run, &keyboardHandler);

    // Wait for the keyboard thread to finish
    if (keyboardThread.joinable())
    {
        keyboardThread.join();
    }

    return 0;
}