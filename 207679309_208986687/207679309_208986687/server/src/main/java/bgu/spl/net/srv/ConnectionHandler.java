package bgu.spl.net.srv;

import bgu.spl.net.api.MessagingProtocol;
import java.io.Closeable;

public interface ConnectionHandler<T> extends Closeable {
   void send(T msg);

   MessagingProtocol<T> getProtocol();

   User<T> getUser();

   void setUser(User<T> user);
}
