#include "../include/StompProtocol.h"
#include <fstream>

StompProtocol::StompProtocol()
    : handler(nullptr), _shouldTerminate(true), subIdCounter(1), receiptCounter(1), currentUserName(""),loggedIn(false){}

StompProtocol::~StompProtocol() {
    delete handler;
}

bool StompProtocol::shouldTerminate(){
    return _shouldTerminate;
}

void StompProtocol::processKeyBoardCommand(std::string command){
    std::stringstream ss(command);
    std::string word;
    std::vector<std::string> args;
    while (ss >> word)
        args.push_back(word);
    if (args.empty())
        return;
    std::string commandName = args[0];
    if (commandName == "login")
        handleLogin(args);
    else if(!loggedIn)
        std::cout << "Please Log in First" << std::endl;
    else if (commandName == "join")
        handleJoin(args);
    else if (commandName == "exit")
        handleExit(args);
    else if (commandName == "report")
        handleReport(args);
    else if (commandName == "summary")
        handleSummary(args);
    else if (commandName == "logout")
        handleLogout(args);
}

void StompProtocol::handleLogin(const std::vector<std::string>& args){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::string hostPort = args[1];
    size_t colonPos = hostPort.find(':');
    std::string host = hostPort.substr(0, colonPos);
    short port = (short)std::stoi(hostPort.substr(colonPos + 1));
    std::string username = args[2];
    std::string password = args[3];
    if (handler)
        delete handler;
    handler = new ConnectionHandler(host, port);
    if (!handler->connect()) {
        std::cout << "Could not connect to server" << std::endl;
        delete handler;
        handler = nullptr;
        return;
    }
    std::stringstream ss;
    ss << "CONNECT" << "\n";
    ss << "accept-version:1.2" << "\n";
    ss << "host:stomp.cs.bgu.ac.il" << "\n";
    ss << "login:" << username << "\n";
    ss << "passcode:" << password << "\n";
    ss << "\n";
    std::string frame = ss.str();
    if (handler->sendFrameAscii(frame, '\0')) {
        currentUserName = username; 
        _shouldTerminate = false;
    } else {
        std::cout << "Socket error: Disconnected" << std::endl;
        closeInternal();
    }
}

void StompProtocol::handleJoin(const std::vector<std::string>& args){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::string gameName = args[1];
    if (subscriptions.count(gameName) > 0) {
        std::cout << "Already subscribed to " << gameName << std::endl;
        return;
    }
    std::stringstream ss;
    ss << "SUBSCRIBE" << "\n";
    ss << "destination:/" << gameName << "\n";
    ss << "id:" << subIdCounter << "\n";
    ss << "receipt:" << receiptCounter << "\n";
    ss << "\n";
    subscriptions[gameName] = subIdCounter;
    pendingReceipts[receiptCounter] = "Joined channel " + gameName;
    subIdCounter++;
    receiptCounter++;
    std::string frame = ss.str();
    if (!handler->sendFrameAscii(frame, '\0')) {
        std::cout << "Socket error: Disconnected" << std::endl;
        closeInternal();
    }
}

void StompProtocol::handleExit(const std::vector<std::string>& args){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::string gameName = args[1];
    if (subscriptions.find(gameName) == subscriptions.end()) {
        std::cout << "You are not subscribed to " << gameName << std::endl;
        return;
    }
    int subId = subscriptions[gameName];
    std::stringstream ss;
    ss << "UNSUBSCRIBE" << "\n";
    ss << "id:" << subId<< "\n";
    ss << "receipt:" << receiptCounter << "\n";
    ss << "\n";
    pendingReceipts[receiptCounter] = "Exited channel " + gameName;
    subscriptions.erase(gameName);
    receiptCounter++;
    std::string frame = ss.str();
    if (!handler->sendFrameAscii(frame, '\0')) {
        std::cout << "Socket error: Disconnected" << std::endl;
        closeInternal();
    }
}

void StompProtocol::handleReport(const std::vector<std::string>& args){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::string file = args[1];
    names_and_events data;
    data = parseEventsFile(file);
    std::string gameName = data.team_a_name + "_" + data.team_b_name;
    for (const Event& event : data.events) {
        std::stringstream ss;
        ss << "SEND" << "\n";
        ss << "destination:/" << gameName<< "\n";
        ss << "file name:/" << file << "\n";
        ss << "\n";
        ss << "user:" << currentUserName << "\n";
        ss << "team a:" << event.get_team_a_name() << "\n";
        ss << "team b:" << event.get_team_b_name() << "\n";
        ss << "event name:" << event.get_name() << "\n";
        ss << "time:" << event.get_time() << "\n";
        ss << "general game updates:\n";
        for (const auto& pair : event.get_game_updates()) {
            ss << pair.first << ":" << pair.second << "\n";
        }
        ss << "team a updates:\n";
        for (const auto& pair : event.get_team_a_updates()) {
            ss << pair.first << ":" << pair.second << "\n";
        }
        ss << "team b updates:\n";
        for (const auto& pair : event.get_team_b_updates()) {
            ss << pair.first << ":" << pair.second << "\n";
        }
        ss << "description:" << event.get_discription() << "\n";
        std::string frame = ss.str();
        if (!handler->sendFrameAscii(frame, '\0')) {
            std::cout << "Socket error: Disconnected" << std::endl;
            closeInternal();
        }
        gamesEvents[gameName][currentUserName].push_back(event);
    }
    std::vector<Event>& userEvents = gamesEvents[gameName][currentUserName];
    std::sort(userEvents.begin(), userEvents.end(), [](const Event& a, const Event& b) {
        bool a_before_half = true;
        bool b_before_half = true;
        if (a.get_game_updates().count("before halftime"))
            a_before_half = (a.get_game_updates().at("before halftime") == "true");
        if (b.get_game_updates().count("before halftime"))
            b_before_half = (b.get_game_updates().at("before halftime") == "true");
        if (a_before_half != b_before_half) 
            return a_before_half;
        return a.get_time() < b.get_time();    
    });
}

void StompProtocol::handleSummary(const std::vector<std::string>& args){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::string userName = args[2];
    std::string gameName = args[1];
    std::string fileName = args[3];
    if (gamesEvents.find(gameName) == gamesEvents.end() || 
        gamesEvents[gameName].find(userName) == gamesEvents[gameName].end()) {
        std::cout << "No stats found for game " << gameName << " and user " << userName << std::endl;
        return;
    }
    std::map<std::string, std::string> generalStats;
    std::map<std::string, std::string> teamAStats;
    std::map<std::string, std::string> teamBStats;
    const std::vector<Event>& events = gamesEvents[gameName][userName];
    for (const auto& event : gamesEvents[gameName][userName]) {
        for (const auto& pair : event.get_game_updates()) {
            generalStats[pair.first] = pair.second;
        }
        for (const auto& pair : event.get_team_a_updates()) {
            teamAStats[pair.first] = pair.second;
        }
        for (const auto& pair : event.get_team_b_updates()) {
            teamBStats[pair.first] = pair.second;
        }
    }
    std::ofstream file(fileName);
    file << events[0].get_team_a_name() << " vs " << events[0].get_team_b_name() << "\n";
    file << "Game stats:\n";
    file << "General stats:\n";
    for (const auto& pair : generalStats) {
        file << pair.first << ": " << pair.second << "\n";
    }

    file << events[0].get_team_a_name() << " stats:\n";
    for (const auto& pair : teamAStats) {
        file << pair.first << ": " << pair.second << "\n";
    }

    file << events[0].get_team_b_name() << " stats:\n";
    for (const auto& pair : teamBStats) {
        file << pair.first << ": " << pair.second << "\n";
    }

    file << "Game event reports:\n";
    for (const auto& event : events) {
        file << event.get_time() << " - " << event.get_name() << ":\n\n";
        file << event.get_discription() << "\n\n\n";
    }

    file.close();
}

void StompProtocol::handleLogout(const std::vector<std::string>& args){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::stringstream ss;
    ss << "DISCONNECT" << "\n";
    ss << "receipt:" << receiptCounter << "\n";
    ss << "\n";
    pendingReceipts[receiptCounter] = "Socket closed";
    receiptCounter++;
    std::string frame = ss.str();
    if (!handler->sendFrameAscii(frame, '\0')) {
        std::cout << "Socket error: Disconnected" << std::endl;
        closeInternal();
    }
}

void StompProtocol::processServerFrame(std::string frame){
    std::stringstream ss(frame);
    std::string line;
    std::string command;
    std::map<std::string, std::string> headers;
    std::string body;
    std::getline(ss, command);
    while (std::getline(ss, line) && !line.empty()) {
        size_t colonPos = line.find(':');
        if (colonPos != std::string::npos) {
            std::string key = line.substr(0, colonPos);
            std::string value = line.substr(colonPos + 1);
            headers[key] = value;
        }
    }
    std::stringstream bodySS;
    bodySS << ss.rdbuf(); 
    body = bodySS.str();

    if (command == "CONNECTED")
        handleConnected(headers, body);
    else if (command == "MESSAGE")
        handleMessage(headers, body);
    else if (command == "RECEIPT")
        handleReceipt(headers, body);
    else
        handleError(headers, body);
}
void StompProtocol::handleConnected(const std::map<std::string, std::string>& headers, const std::string& body){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::cout << "Login successful" << std::endl;
    loggedIn = true;
}

void StompProtocol::handleMessage(const std::map<std::string, std::string>& headers, const std::string& body){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::stringstream ss(body); 
    std::string line;
    std::string channel = headers.at("destination");
    std::string team_a_name;
    std::string team_b_name;
    std::string name;
    std::string userName;
    int time;
    std::map<std::string, std::string> game_updates;
    std::map<std::string, std::string> team_a_updates;
    std::map<std::string, std::string> team_b_updates;
    std::string description;
    size_t colonPos;
    std::string arg;
    while (std::getline(ss, line)) {
        if (line.find("user:") == 0) {
            userName = line.substr(5);
        }
        else if (line.find("team a:") == 0) {
            team_a_name = line.substr(7);
        }
        else if (line.find("team b:") == 0) {
            team_b_name = line.substr(7);
        }
        else if (line.find("event name:") == 0) {
            name = line.substr(11);
        }
        else if (line.find("time:") == 0) {
            time = std::stoi(line.substr(5));
        }
        else if (line.find("description:") == 0) {
            description = line.substr(12);
        }
        else if (line.size() >= 21 && line.substr(0, 21) == "general game updates:") {
            while (std::getline(ss, line) && !(line.size() >= 15 && line.substr(0, 15) == "team a updates:")) {
                size_t colonPos = line.find(':');
                if (colonPos != std::string::npos) {
                    std::string key = line.substr(0, colonPos);
                    std::string value = line.substr(colonPos + 1);
                    game_updates[key] = value;
                }
            }
        }
        if (line.size() >= 15 && line.substr(0, 15) == "team a updates:") {
            while (std::getline(ss, line) && !(line.size() >= 15 && line.substr(0, 15) == "team b updates:")) {
                size_t colonPos = line.find(':');
                if (colonPos != std::string::npos) {
                    std::string key = line.substr(0, colonPos);
                    std::string value = line.substr(colonPos + 1);
                    team_a_updates[key] = value;
                }
            }
        }
        if (line.size() >= 15 && line.substr(0, 15) == "team b updates:") {
            while (std::getline(ss, line)) {
                if (line.size() >= 12 && line.substr(0, 12) == "description:") {
                    description = line.substr(12);
                    break;
                }
                if (line.empty()) continue;
                size_t colonPos = line.find(':');
                if (colonPos != std::string::npos) {
                    std::string key = line.substr(0, colonPos);
                    std::string value = line.substr(colonPos + 1);
                    team_b_updates[key] = value;
                }
            }
        }   
    }

    Event event(team_a_name, team_b_name, name, time, game_updates, team_a_updates, team_b_updates, description);
    std::string gameName = team_a_name + "_" + team_b_name;
    gamesEvents[gameName][userName].push_back(event);
    std::sort(gamesEvents[gameName][userName].begin(), gamesEvents[gameName][userName].end(), [](const Event& a, const Event& b) {
        bool a_before_half = true;
        bool b_before_half = true;
        if (a.get_game_updates().count("before halftime"))
            a_before_half = (a.get_game_updates().at("before halftime") == "true");
        if (b.get_game_updates().count("before halftime"))
            b_before_half = (b.get_game_updates().at("before halftime") == "true");
        if (a_before_half != b_before_half) 
            return a_before_half;
        return a.get_time() < b.get_time();    
    });
}

void StompProtocol::handleReceipt(const std::map<std::string, std::string>& headers, const std::string& body){
    std::lock_guard<std::mutex> lock(stateMutex);
    int receiptId = std::stoi(headers.at("receipt-id"));
    std::string msg = pendingReceipts.at(receiptId);
    std::cout << msg << std::endl;
    if (msg.find("Socket closed") != std::string::npos) {
            closeInternal();       
    }
    pendingReceipts.erase(receiptId);
}

void StompProtocol::handleError(const std::map<std::string, std::string>& headers, const std::string& body){
    std::lock_guard<std::mutex> lock(stateMutex);
    std::istringstream in(body);
    std::string line;
    int dashes = 0;
    bool take = false;
    std::ostringstream out;
    while (std::getline(in, line)) {
        if (line == "-----") {
            dashes++;
            if (dashes == 2){ 
                take = true;
                continue;
            }
        }
        if (take)
            out << line << "\n";
    }
    std::string res = out.str();
    if (!res.empty()) 
        res.pop_back();
    std::cout << res << std::endl;
    std::cout << "Socket Closed" << std::endl;
    closeInternal();
}

void StompProtocol::clearState() {
    currentUserName = "";
    subscriptions.clear();
    gamesEvents.clear();
    pendingReceipts.clear();
    subIdCounter = 1; 
    receiptCounter = 1;
    loggedIn = false;
}

void StompProtocol::close() {
    std::lock_guard<std::mutex> lock(stateMutex);
    closeInternal();
}
void StompProtocol::closeInternal() {
    _shouldTerminate = true;
    handler->close();
    clearState();
}
    
    