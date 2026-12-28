#pragma once

#include "../include/ConnectionHandler.h"
#include "../include/event.h"

// Handles STOMP commands, frames and synchronized client state.
class StompProtocol
{
protected:
    ConnectionHandler* handler;
    bool _shouldTerminate;
    int subIdCounter;
    int receiptCounter;
    bool loggedIn;
    std::string currentUserName;
    std::map<std::string, int> subscriptions;
    std::map<int , std::string> pendingReceipts;
    std::map<std::string, std::map<std::string, std::vector<Event>>> gamesEvents;
    std::mutex stateMutex;
private:
    void handleLogin(const std::vector<std::string>& args);
    void handleJoin(const std::vector<std::string>& args);
    void handleExit(const std::vector<std::string>& args);
    void handleReport(const std::vector<std::string>& args);
    void handleLogout(const std::vector<std::string>& args);
    void handleSummary(const std::vector<std::string>& args);
    void handleConnected(const std::map<std::string, std::string>& headers, const std::string& body);
    void handleMessage(const std::map<std::string, std::string>& headers, const std::string& body);
    void handleReceipt(const std::map<std::string, std::string>& headers, const std::string& body);
    void handleError(const std::map<std::string, std::string>& headers, const std::string& body);
    void clearState();
public:
    StompProtocol();
    ~StompProtocol();
    StompProtocol(const StompProtocol&) = delete;
    StompProtocol& operator=(const StompProtocol&) = delete;
    ConnectionHandler* getHandler() { return handler; }
    void processKeyBoardCommand(std::string command);
    void processServerFrame(std::string frame);
    bool shouldTerminate();
    void close();
    void closeInternal();
};
