package bgu.spl.net.api;

import bgu.spl.net.srv.Connections;

public interface StompMessagingProtocol<T> extends MessagingProtocol<T> {
   void start(int var1, Connections<T> f);

   void process(T var1);

   boolean shouldTerminate();
}
