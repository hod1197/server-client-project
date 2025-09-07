package bgu.spl.net.impl.stomp;

import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.impl.stomp.Frames.Frame;
import bgu.spl.net.impl.stomp.Frames.FrameParser;
import bgu.spl.net.srv.Connections;

public class StompMessagingProtocolStringImpl implements StompMessagingProtocol<String> {
   private boolean shouldTerminate = false;
   private Integer connectionId;
   private Connections<String> connections;

   public void process(String msg) {
      Frame frame = FrameParser.Parse(msg, this.connections, this.connectionId);
      frame.process();
   }

   public boolean shouldTerminate() {
      return this.shouldTerminate;
   }

   public void start(int connectionId, Connections<String> connections) {
      this.connectionId = connectionId;
      this.connections = connections;
   }
}
