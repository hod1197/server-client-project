package bgu.spl.net.srv;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;

public class BlockingConnectionHandler<T> implements Runnable, ConnectionHandler<T> {
   private final MessagingProtocol<T> protocol;
   private final MessageEncoderDecoder<T> encdec;
   private final Socket sock;
   private BufferedInputStream in;
   private BufferedOutputStream out;
   private volatile boolean connected = true;
   private User<T> user = null;

   public BlockingConnectionHandler(Socket sock, MessageEncoderDecoder<T> reader, MessagingProtocol<T> protocol) {
      this.sock = sock;
      this.encdec = reader;
      this.protocol = protocol;
   }

   public void run() {
      try {
         Socket sock = this.sock;
         Throwable f = null;

         try {
            this.in = new BufferedInputStream(sock.getInputStream());
            this.out = new BufferedOutputStream(sock.getOutputStream());

            int read;
            while(!this.protocol.shouldTerminate() && this.connected && (read = this.in.read()) >= 0) {
               T nextMessage = this.encdec.decodeNextByte((byte)read);
               if (nextMessage != null) {
                  this.protocol.process(nextMessage);
               }
            }
         } catch (Throwable f1) {
            f = f1;
            throw f1;
         } finally {
            if (sock != null) {
               if (f != null) {
                  try {
                     sock.close();
                  } catch (Throwable f2) {
                     f.addSuppressed(f2);
                  }
               } else {
                  sock.close();
               }
            }

         }
      } catch (IOException e) {
         e.printStackTrace();
      }

   }

   public void close() throws IOException {
      this.connected = false;
      this.sock.close();
   }

   public synchronized void send(T msg) {
      try {
         this.out.write(this.encdec.encode(msg));
         this.out.flush();
      } catch (IOException q) {
         q.printStackTrace();
      }

   }

   public MessagingProtocol<T> getProtocol() {
      return this.protocol;
   }

   public User<T> getUser() {
      return this.user;
   }

   public void setUser(User<T> user) {
      this.user = user;
   }
}
