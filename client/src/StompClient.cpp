#include <stdlib.h>
#include "../include/ConnectionHandler.h"
#include "../include/StompProtocol.h"

int main(int argc, char *argv[]) {
	StompProtocol protocol;
	std::thread* socketThread = nullptr;
	while (1) {
		const short bufsize = 1024;
		char buf[bufsize];
		std::cin.getline(buf, bufsize);
		std::string line(buf);
		if (protocol.shouldTerminate() && socketThread != nullptr) {
            socketThread->join(); 
            delete socketThread;  
            socketThread = nullptr; 
        }
		protocol.processKeyBoardCommand(line);
		if (!protocol.shouldTerminate() && socketThread == nullptr) {

			socketThread = new std::thread([&protocol]() {
                while (!protocol.shouldTerminate()) {
                    std::string answer;
                    if (!protocol.getHandler()->getFrameAscii(answer,'\0')) {
                        std::cout << "Disconnected. Exiting socket thread." << std::endl;
						protocol.close();
                        break;
                    }
                    if (!answer.empty() && answer.back() == '\0')
    					answer.pop_back();
                    protocol.processServerFrame(answer);
                }
            });
		}
	}
	if (socketThread) {
        socketThread->join();
        delete socketThread;
    }
	return 0;
}