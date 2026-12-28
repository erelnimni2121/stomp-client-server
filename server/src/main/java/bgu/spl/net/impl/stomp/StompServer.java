package bgu.spl.net.impl.stomp;

import java.util.function.Supplier;
import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessageEncoderDecoderImpl;
import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.api.StompMessagingProtocolImpl;
import bgu.spl.net.srv.Server;

public class StompServer {

    public static void main(String[] args) {
        if (args.length < 2) {
            System.out.println("expected 2 arguments");
            System.exit(1);
        }
        int port = Integer.parseInt(args[0]);
        String serverType = args[1];
        Server<String> server = null;
        if (serverType.equals("tpc")) {
            server = Server.threadPerClient(
                    port,
                    () -> new StompMessagingProtocolImpl(), 
                    () -> new MessageEncoderDecoderImpl()
            );
        } 
        else if (serverType.equals("reactor")) {
            server = Server.reactor(
                    100,
                    port,
                    () -> new StompMessagingProtocolImpl(),
                    () -> new MessageEncoderDecoderImpl()
            );
        } else {
            System.out.println("Unknown server type: " + serverType);
            System.exit(1);
        }
        if (server != null) {
            server.serve();
        }
    }
}
