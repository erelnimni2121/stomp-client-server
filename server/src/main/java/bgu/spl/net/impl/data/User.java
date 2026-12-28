package bgu.spl.net.impl.data;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

public class User {
	public final String name;
	public final String password;
	private volatile int connectionId;
	private volatile boolean isLoggedIn = false;
	private ConcurrentHashMap<Integer, String> channelBySubID = new ConcurrentHashMap<>();


	public User(int connectionId, String name, String password) {
		this.connectionId = connectionId;
		this.name = name;
		this.password = password;
	}

	public boolean isLoggedIn() {
		return isLoggedIn;
	}

	public void login() {
		isLoggedIn = true;
	}

	public void logout() {
		isLoggedIn = false;
		channelBySubID = new ConcurrentHashMap<>();
	}

	public int getConnectionId() {
		return connectionId;
	}

	public void setConnectionId(int connectionId) {
		this.connectionId = connectionId;
	}

	public void addSubscription(int subID, String channel){
		channelBySubID.put(subID, channel);
	}

	public String removeSubscription(int subID){
		return channelBySubID.remove(subID);
	}
	public Collection<String> getSubscribedChannels() {
    	return channelBySubID.values();
	}

	public synchronized boolean tryLogin(int newConnectionId) {
        if (!isLoggedIn) {
            login();
            setConnectionId(newConnectionId);
            return true;
        }
        return false;
    }

}
