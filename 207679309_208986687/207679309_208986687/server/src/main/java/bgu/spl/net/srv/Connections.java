package bgu.spl.net.srv;

import java.util.LinkedList;

public interface Connections<T> {
   boolean send(int connectionId, T msg);

   void disconnect(int connectionId);

   boolean isUserLogedIn(String userName, String Password);

   boolean isLegalLoginInfo(String userName, String Password);

   void login(int connectionId, String userName, String password);

   void logout(int connectionId);

   void subscribe(String channel, int subscriptionId, int connectionId);

   void unsubscribe(int subscriptionId, int connectionId);

   ConnectionHandler<T> getHandler(int connectionId);

   void addConnectionHandler(ConnectionHandler<T> handler, int connectionId);

   boolean isChannelAndSubscribe(String channel, int connectionId);

   LinkedList<Integer> getConnectionIdsOfChannel(String channel);

   int getAndIncMsgIdCounter();
}
