package bgu.spl.net.srv;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import bgu.spl.net.impl.data.Database;


public class ConnectionsImpl<T> implements Connections<T>{
    private final ConcurrentHashMap<Integer,ConnectionHandler<T>> connections = new ConcurrentHashMap<>();
    private Database database = Database.getInstance();
    private static AtomicInteger msgIdCounter = new AtomicInteger(0);

    public boolean send(int connectionId, T msg){
        ConnectionHandler<T> handler = connections.get(connectionId);
        if (handler != null) {
            handler.send(msg);
            return true;
        }
        return false;
    }

    public void send(String channel, T msg){
        ConcurrentHashMap<Integer, Integer> temp = database.getChannelSubscribers(channel);
        if (temp != null) {
            String newMsg = "";
            for(Integer connectionId : temp.keySet()){
                int subID = temp.get(connectionId);
                newMsg = "MESSAGE" + "\n" + "subscription:" + subID + "\n" + "message-id:" + msgIdCounter.getAndIncrement() + "\n" + "destination:" + channel + "\n" + "\n" + msg.toString() + "\n";
                T castedMsg = (T) newMsg;
                send(connectionId, castedMsg);   
            }
        }
    }

    public void disconnect(int connectionId){
        if (connections.containsKey(connectionId)) 
            connections.remove(connectionId);
        database.disconnect(connectionId);
    }
    
    public void addConnection(int connectionId, ConnectionHandler<T> handler) {
        connections.put(connectionId, handler);
    }
}
