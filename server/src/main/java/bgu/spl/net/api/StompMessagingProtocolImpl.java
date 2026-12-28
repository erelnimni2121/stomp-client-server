package bgu.spl.net.api;
import bgu.spl.net.srv.Connections;
import java.util.HashMap;
import java.util.Map;
import bgu.spl.net.impl.data.Database;
import bgu.spl.net.impl.data.User;
import bgu.spl.net.impl.data.LoginStatus;

public class StompMessagingProtocolImpl implements StompMessagingProtocol<String> {
    private Connections<String> con;
    private int id;
    private boolean error = false;
    private String toSend = null;
    private Map<String, String> headers = new HashMap<>();
    private String body = "";
    private Database database = Database.getInstance();
    private boolean shouldTerminate = false;
    public void start(int connectionId, Connections<String> connections){
        this.con = connections;
        this.id = connectionId;
    }

    public void process(String message){
        toSend = null;
        body = "";
        error = false;
        headers = new HashMap<>();
        int splitIndex = message.indexOf("\n\n");
        String headersPart="";
        if (splitIndex == -1)
            generateError(message, "malformed frame received", "Frame must contain an empty line between headers and body");
        else {
            headersPart = message.substring(0, splitIndex);
            body = message.substring(splitIndex + 2); 
            String[] lines = headersPart.split("\n");
            if (lines.length != 0) {
                String command = lines[0].trim();
                int i = 1;
                boolean wrongHeaderSyntax = false;
                while (i < lines.length && !lines[i].trim().isEmpty()) {
                    String[] parts = lines[i].split(":", 2); 
                    if (parts.length == 2) {
                        headers.put(parts[0].trim(), parts[1].trim());
                    }
                    else
                        wrongHeaderSyntax = true;
                    i++;
                }
                if (wrongHeaderSyntax) {
                    generateError(message , "malformed frame received" , "Header did not contain \":\"");
                }
                else{
                    switch (command) {
                        case "CONNECT":
                            processConnect(message);
                            if (toSend != null && !error) {
                                con.send(id, toSend);
                            }
                            break;

                        case "SEND":
                            String sendToChannel = processSend(message);
                            if (toSend != null && !error) {
                                con.send(sendToChannel, toSend);
                            }
                            break;
                        
                        case "SUBSCRIBE":
                            processSubscribe(message);
                            break;

                        case "UNSUBSCRIBE":
                            processUnsubscribe(message);
                            break;

                        case "DISCONNECT":
                            processDisconnect(message);
                            break;
                            
                        default:
                            generateError(message, "Unknown command received", "There is no such command");
                            break;
                    }
                    if (!command.equals("DISCONNECT") && headers.get("receipt") != null && !error) {
                        generateReceipt(headers.get("receipt"));
                        con.send(id, toSend);
                    }
                }
            }
        }
    }

    private void processConnect(String received){
        if (headers.get("accept-version") == null)
            generateError(received, "malformed frame received", "Did not contain an accept-version header, which is REQUIRED for message propagation.");
        else if(!headers.get("accept-version").equals("1.2"))
            generateError(received, "malformed frame received", "incorrect version - should be 1.2");
        else if (headers.get("host") == null)
            generateError(received, "malformed frame received", "Did not contain a host header, which is REQUIRED for message propagation.");
        else if (!headers.get("host").equals("stomp.cs.bgu.ac.il"))
            generateError(received, "malformed frame received", "incorrect host - should be stomp.cs.bgu.ac.il");
        else if (headers.get("login") == null)
            generateError(received, "malformed frame received", "Did not contain a login header, which is REQUIRED for message propagation.");
        else if (headers.get("passcode") == null)
            generateError(received, "malformed frame received", "Did not contain a passcode header, which is REQUIRED for message propagation.");
        else if (body != null && !body.isEmpty()) 
            generateError(received, "malformed frame received", "Contain body message, which HAS TO be empty for message propagation.");
        else{
            String userName = headers.get("login");
            String pass = headers.get("passcode");
            LoginStatus status = database.login(id, userName, pass);
            switch (status) {
                case LOGGED_IN_SUCCESSFULLY:
                    toSend = "CONNECTED" + "\n" + "version:1.2" + "\n" + "\n";
                    break;
                case ADDED_NEW_USER:
                    toSend = "CONNECTED" + "\n" + "version:1.2" + "\n" + "\n";
                    break;
                case WRONG_PASSWORD:
                    generateError(received, "Could not log in to server", "Wrong password");
                    break;

                case ALREADY_LOGGED_IN:
                    generateError(received, "Could not log in to server", "User already logged in");
                    break;
                    
                case CLIENT_ALREADY_CONNECTED:
                    generateError(received, "Could not log in to server", "The client is already logged in, log out before trying again");
                    break;
            }
        }
    }

    private String processSend(String received){
        String channel = null;
        if (headers.get("destination") == null) 
            generateError(received, "malformed frame received", "Did not contain a destination header, which is REQUIRED for message propagation.");
        else{
            channel = headers.get("destination");
            if (channel != null) 
                channel = channel.trim();
            if(!database.containsChannel(channel))
                generateError(received, "Could not Send Message to Channel", "Channel does not exist");
            if (!database.isSubscribed(channel, id))
                generateError(received, "Could not Send Message to Channel", "Client is not subscribed to the channel");
            else{
                toSend = body;
                String fileName = headers.get("file name"); 
                if (fileName != null) {
                    String username = database.getUserName(id);
                    if (username != null) {
                        database.trackFileUpload(username, fileName, channel);
                    }
                }
            }
        }
        return channel;
    }

    private void processSubscribe(String received){
        if (headers.get("destination") == null) 
            generateError(received, "malformed frame received", "Did not contain a detenation header, which is REQUIRED for message propagation.");
        else if (headers.get("id") == null)
            generateError(received, "malformed frame received", "Did not contain an id header, which is REQUIRED for message propagation.");
        else if(headers.get("id").isEmpty())
            generateError(received, "invalid id", "id must be a number bigger than 0");
        else if (body != null && !body.isEmpty()) 
            generateError(received, "malformed frame received", "Contain body message, which HAS TO be empty for message propagation.");
        else{
            String s = headers.get("id");
            String channel = headers.get("destination");
            boolean valid = true;
            for (int i = 0; i < s.length() && valid; i++) 
                if (!Character.isDigit(s.charAt(i)))
                    valid = false;
            if (!valid)
                generateError(received, "invalid id", "id must be a number bigger than 0");
            else{
                int subID = Integer.parseInt(headers.get("id"));
                if (channel != null && !channel.equals("")){
                    channel = channel.trim();
                    database.subscribe(channel, id, subID);   
                }
                else 
                    generateError(received, "invalid channel", "channel must not be empty");
            }
        }
    }

    private void processUnsubscribe(String received){
        if (headers.get("id") == null)
            generateError(received, "malformed frame received", "Did not contain an subscription id header, which is REQUIRED for message propagation.");
        else if(headers.get("id").isEmpty())
            generateError(received, "invalid subscription id", "subscription id must be a number bigger than 0");
        else if (body != null && !body.isEmpty()) 
            generateError(received, "malformed frame received", "Contain body message, which HAS TO be empty for message propagation.");
        else{
            String s = headers.get("id");
            boolean valid = true;
            for (int i = 0; i < s.length() && valid; i++) 
                if (!Character.isDigit(s.charAt(i)))
                    valid = false;
            if (!valid)
                generateError(received, "invalid id", "id must be a number bigger than 0");
            else{
                int subID = Integer.parseInt(headers.get("id"));
                String removed = database.unsubscribe(id, subID);
                if (removed == null) 
                    generateError(received, "invalid id", "id must be a subscription ID of an existing channel");

            }   
        }
    }

    private void processDisconnect(String received){
        if (headers.get("receipt") == null) 
            generateError(received, "malformed frame received", "Did not contain a receipt header, which is REQUIRED for message propagation.");
        else if (body != null && !body.isEmpty()) 
            generateError(received, "malformed frame received", "Contain body message, which HAS TO be empty for message propagation.");
        else{
            generateReceipt(headers.get("receipt"));
            shouldTerminate = true;
            con.send(id, toSend);
            database.logout(id);
            con.disconnect(id);
        }
        
    }

    private void generateError(String received, String headerError,String bodyError){
        error = true;
        toSend = "ERROR" + "\n";
        String receipt = headers.get("receipt");
        if (receipt != null) {
            toSend += "receipt-id: " + receipt + "\n";
        }
        toSend +=  "message: " + headerError + "\n" + "\n" +
                "The message:" + "\n" + 
                "-----" + "\n" + 
                received + "\n" +
                "-----" + "\n" +
                bodyError + "\n";
        con.send(id, toSend);
        shouldTerminate = true;
        con.disconnect(id);
    }
    
    private void generateReceipt(String receiptId){
        toSend = "RECEIPT\n" +
                 "receipt-id:" + receiptId + "\n" +
                 "\n";
    }

    public boolean shouldTerminate(){
        return shouldTerminate;
    }
}
