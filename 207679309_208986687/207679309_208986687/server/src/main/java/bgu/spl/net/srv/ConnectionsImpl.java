package bgu.spl.net.srv;

import java.util.Iterator;
import java.util.LinkedList;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class ConnectionsImpl<T> implements Connections<T> {
   private ConcurrentHashMap<Integer, ConnectionHandler<T>> connectionHandlers = new ConcurrentHashMap();
   private ConcurrentHashMap<String, User<T>> users = new ConcurrentHashMap();
   private ConcurrentHashMap<String, LinkedList<Integer>> channels = new ConcurrentHashMap();
   private AtomicInteger msgIdCounter = new AtomicInteger();

   public boolean send(int connectionId, T msg) {
      ((ConnectionHandler)this.connectionHandlers.get(connectionId)).send(msg);
      return true;
   }

   public void subscribe(String channel, int subscriptionId, int connectionId) {
      Map<Integer, String> userChannels = ((ConnectionHandler)this.connectionHandlers.get(connectionId)).getUser().getChannels();
      userChannels.put(subscriptionId, channel);
      if (!this.channels.containsKey(channel)) {
         this.channels.put(channel, new LinkedList());
      }

      ((LinkedList)this.channels.get(channel)).push(connectionId);
   }

   public void unsubscribe(int subscriptionId, int connectionId) {
      Map<Integer, String> userChannels = ((ConnectionHandler)this.connectionHandlers.get(connectionId)).getUser().getChannels();
      String channel = (String)userChannels.get(subscriptionId);
      ((LinkedList)this.channels.get(channel)).remove(connectionId);
      userChannels.remove(subscriptionId);
   }

   public void disconnect(int connectionId) {
      this.logout(connectionId);
      this.connectionHandlers.remove(connectionId);
   }

   private void unsubscribeFromAllChannels(User<T> user) {
      Iterator f = user.getChannels().values().iterator();

      while(f.hasNext()) {
         String channel = (String)f.next();
         int userid = user.getConnectionId();
         ((LinkedList)this.channels.get(channel)).remove(userid);
      }

      user.getChannels().clear();
   }

   public boolean isLegalLoginInfo(String userName, String Password) {
      return !this.users.containsKey(userName) || ((User)this.users.get(userName)).getPassword().equals(Password);
   }

   public boolean isUserLogedIn(String userName, String Password) {
      return this.users.containsKey(userName) && ((User)this.users.get(userName)).getIsConnected();
   }

   public void login(int connectionId, String userName, String password) {
      ConnectionHandler<T> newHandler = (ConnectionHandler)this.connectionHandlers.get(connectionId);
      User user;
      if (!this.users.containsKey(userName)) {
         user = new User(connectionId, userName, password, (ConnectionHandler)this.connectionHandlers.get(connectionId));
         this.loginNewUser(userName, user);
      } else {
         user = (User)this.users.get(userName);
         this.loginExistingUser(connectionId, user, newHandler);
      }

      newHandler.setUser(user);
   }

   private void loginNewUser(String userName, User<T> user) {
      this.users.put(userName, user);
   }

   private void loginExistingUser(int connectionId, User<T> user, ConnectionHandler<T> newHandler) {
      user.setIsConnected(true);
      user.setConnectionId(connectionId);
      user.setConnectionHandler(newHandler);
   }

   public void logout(int connectionId) {
      User<T> user = ((ConnectionHandler)this.connectionHandlers.get(connectionId)).getUser();
      if (user != null) {
         this.unsubscribeFromAllChannels(user);
         user.setIsConnected(false);
         user.setConnectionHandler((ConnectionHandler)null);
         user.setConnectionId(-1);
      }

   }

   public void addConnectionHandler(ConnectionHandler<T> handler, int connectionId) {
      this.connectionHandlers.put(connectionId, handler);
   }

   public ConnectionHandler<T> getHandler(int connectionId) {
      return (ConnectionHandler)this.connectionHandlers.get(connectionId);
   }

   public boolean isChannelAndSubscribe(String channel, int connectionId) {
      return this.channels.containsKey(channel) && ((ConnectionHandler)this.connectionHandlers.get(connectionId)).getUser().getChannels().contains(channel);
   }

   public LinkedList<Integer> getConnectionIdsOfChannel(String channel) {
      return (LinkedList)this.channels.get(channel);
   }

   public int getAndIncMsgIdCounter() {
      return this.msgIdCounter.getAndIncrement();
   }
}
