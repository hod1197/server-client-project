package bgu.spl.net.impl.echo;

import bgu.spl.net.api.MessagingProtocol;
import bgu.spl.net.srv.Connections;
import java.time.LocalDateTime;

public class EchoProtocol implements MessagingProtocol<String> {
   private boolean shouldTerminate = false;

   public void process(String msg) {
      this.shouldTerminate = "bye".equals(msg);
      System.out.println("[" + LocalDateTime.now() + "]: " + msg);
   }

   public boolean shouldTerminate() {
      return this.shouldTerminate;
   }

   public void start(int connectionId, Connections<String> connections) {
   }
}
