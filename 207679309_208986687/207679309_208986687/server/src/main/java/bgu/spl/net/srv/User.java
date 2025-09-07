package bgu.spl.net.srv;

import java.util.concurrent.ConcurrentHashMap;

public class User<T> {
   private int connectionId;
   private final String username;
   private final String password;
   private boolean isConnected;
   private ConnectionHandler<T> connectionHandler;
   private final ConcurrentHashMap<Integer, String> channels;

   public User(int connectionId, String username, String password, ConnectionHandler<T> connectionHandler) {
      this.connectionId = connectionId;
      this.username = username;
      this.password = password;
      this.connectionHandler = connectionHandler;
      this.isConnected = true;
      this.channels = new ConcurrentHashMap();
   }

   public int getConnectionId() {
      return this.connectionId;
   }

   public String getUsername() {
      return this.username;
   }

   public String getPassword() {
      return this.password;
   }

   public boolean getIsConnected() {
      return this.isConnected;
   }

   public ConnectionHandler<T> getConnectionHandler() {
      return this.connectionHandler;
   }

   public ConcurrentHashMap<Integer, String> getChannels() {
      return this.channels;
   }

   public void setIsConnected(boolean isConnected) {
      this.isConnected = isConnected;
   }

   public void setConnectionId(int connectionId) {
      this.connectionId = connectionId;
   }

   public void setConnectionHandler(ConnectionHandler<T> handler) {
      this.connectionHandler = handler;
   }
}
