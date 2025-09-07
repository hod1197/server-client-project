package bgu.spl.net.srv;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.function.Supplier;

public abstract class BaseServer<T> implements Server<T> {
   private final int port;
   private final Supplier<MessagingProtocol<T>> protocolFactory;
   private final Supplier<MessageEncoderDecoder<T>> encdecFactory;
   private ServerSocket sock;
   private Connections<T> connections;
   private int connectionIdCounter = 0;

   public BaseServer(int port, Supplier<MessagingProtocol<T>> protocolFactory, Supplier<MessageEncoderDecoder<T>> encdecFactory) {
      this.port = port;
      this.protocolFactory = protocolFactory;
      this.encdecFactory = encdecFactory;
      this.sock = null;
   }

   public void serve() {
      try {
         ServerSocket serverSock = new ServerSocket(this.port);
         Throwable f = null;

         try {
            System.out.println("Server started");
            this.connections = new ConnectionsImpl();
            this.sock = serverSock;

            while(!Thread.currentThread().isInterrupted()) {
               Socket clientSock = serverSock.accept();
               BlockingConnectionHandler<T> handler = new BlockingConnectionHandler(clientSock, (MessageEncoderDecoder)this.encdecFactory.get(), (MessagingProtocol)this.protocolFactory.get());
               handler.getProtocol().start(this.connectionIdCounter, this.connections);
               this.connections.addConnectionHandler(handler, this.connectionIdCounter);
               ++this.connectionIdCounter;
               this.execute(handler);
            }
         } catch (Throwable f1) {
            f = f1;
            throw f1;
         } finally {
            if (serverSock != null) {
               if (f != null) {
                  try {
                     serverSock.close();
                  } catch (Throwable e) {
                     f.addSuppressed(e);
                  }
               } else {
                  serverSock.close();
               }
            }

         }
      } catch (IOException e) {
      }

      System.out.println("server closed :(");
   }

   public void close() throws IOException {
      if (this.sock != null) {
         this.sock.close();
      }

   }

   protected abstract void execute(BlockingConnectionHandler<T> b);
}