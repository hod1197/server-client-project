package bgu.spl.net.api;

import bgu.spl.net.srv.Connections;

public interface MessagingProtocol<T> {
   void start(int var1, Connections<T> f);

   void process(T var1);

   boolean shouldTerminate();
}
