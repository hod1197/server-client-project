package bgu.spl.net.impl.stomp.Frames;

import bgu.spl.net.srv.Connections;
import java.io.IOException;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;

public class SendFrame extends Frame {
   SendFrame(String body, Map<String, String> headers, Connections<String> connections, int connectionId) {
      super(headers, body, connections, connectionId);
   }

   public void process() {
      boolean shouldSend = true;

      try {
         this.checkDestination();
      } catch (IOException e) {
         shouldSend = false;
         String[] SummaryAndBodyErr = e.getMessage().split(":", 2);
         FrameUtil.handleError(this, SummaryAndBodyErr[0], SummaryAndBodyErr[1], this.connections, this.connectionId, (String)this.headers.get("receipt"));
      }

      if (shouldSend) {
         this.forwardMsg();
         if (this.headers.containsKey("receipt")) {
            FrameUtil.sendReceiptFrame((String)this.headers.get("receipt"), this.connections, this.connectionId);
         }
      }

   }

   private void forwardMsg() {
      LinkedList<Integer> connectionIdsOfChannel = this.connections.getConnectionIdsOfChannel(((String)this.headers.get("destination")).substring(1));
      Iterator iter = connectionIdsOfChannel.iterator();

      while(iter.hasNext()) {
         int connectionId = (Integer)iter.next();
         this.connections.send(connectionId, (new MessageFrame(this.body, this.createMsgHeaders(this.connections.getAndIncMsgIdCounter()), this.connections, connectionId)).toString());
      }

   }

   private Map<String, String> createMsgHeaders(int MsgId) {
      Map<String, String> msgHeaders = new ConcurrentHashMap(this.headers);
      msgHeaders.put("message-id", String.valueOf(MsgId));
      this.putSubscriptionInHeaders(msgHeaders);
      return msgHeaders;
   }

   private void putSubscriptionInHeaders(Map<String, String> msgHeaders) {
      Map<Integer, String> userChannels = this.connections.getHandler(this.connectionId).getUser().getChannels();
      Iterator iter = userChannels.entrySet().iterator();

      while(iter.hasNext()) {
         Entry<Integer, String> entry = (Entry)iter.next();
         if (((String)this.headers.get("destination")).equals(entry.getValue())) {
            msgHeaders.put("subscription", String.valueOf(entry.getKey()));
         }
      }

   }

   private void checkDestination() throws IOException {
      if (!this.headers.containsKey("destination")) {
         throw new IOException("Frame doesn't contain destination header:SEND frame must contain destination header");
      } else if (!this.connections.isChannelAndSubscribe(((String)this.headers.get("destination")).substring(1), this.connectionId)) {
         throw new IOException("channel doesn't exist or you're not subsribe to it:You tried to send a message to an illegal channel");
      }
   }

   public String getCommand() {
      return "SEND";
   }
}
