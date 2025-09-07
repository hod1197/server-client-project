package bgu.spl.net.impl.stomp.Frames;

import bgu.spl.net.srv.Connections;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;

public class FrameParser {
   // Parses error message into a frame object
   public static Frame Parse(String msg, Connections<String> connections, int connectionId) {
      Queue<String> msgLinesQueue = new LinkedList(Arrays.asList(msg.split("\\n")));
      String frameCommandType = (String) msgLinesQueue.remove(); // Removes empty line seperating headers and body
      Map<String, String> headers = getHeaders(msgLinesQueue);
      if (!msgLinesQueue.isEmpty() && ((String) msgLinesQueue.peek()).equals("")) {
         msgLinesQueue.remove();
      }

      String body = getBody(msgLinesQueue);
      Frame frame = BuildFrameByCommandType(frameCommandType, headers, body, connections, connectionId);
      return frame;
   }

   // Extracts the body from the message lines
   private static Map<String, String> getHeaders(Queue<String> msgLinesQueue) {
      ConcurrentHashMap headers = new ConcurrentHashMap();

      while (!msgLinesQueue.isEmpty() && !((String) msgLinesQueue.peek()).equals("")) {
         String[] keyVal = ((String) msgLinesQueue.remove()).split(":");
         headers.put(keyVal[0], keyVal[1]);
      }

      return headers;
   }

   private static String getBody(Queue<String> msgLinesQueue) {
      String body;
      for (body = ""; !msgLinesQueue.isEmpty()
            & msgLinesQueue.peek() != "\u0000"; body = body + (String) msgLinesQueue.remove() + "\n") {
      }

      return body;
   }

   private static Frame BuildFrameByCommandType(String frameCommandType, Map<String, String> headers, String body,
         Connections<String> connections, int connectionId) {

      switch (frameCommandType) {
         case "CONNECT":
            return new ConnectFrame(body, headers, connections, connectionId);

         case "CONNECTED":
            return new ConnectedFrame(body, headers, connections, connectionId);

         case "DISCONNECTED":
            return new DisconnectFrame(body, headers, connections, connectionId);

         case "MESSAGE":

            return new MessageFrame(body, headers, connections, connectionId);

         case "RECEIPT":

            return new ReceiptFrame(body, headers, connections, connectionId);
         case "SEND":

         case "SUBSCRIBE":
            return new SubscribeFrame(body, headers, connections, connectionId);

         case "UNSUBSCRIBE":
            return new UnsubscribeFrame(body, headers, connections, connectionId);

         case "ERROR":
            return new ErrorFrame(body, headers, connections, connectionId);

         default:
            return null;
      }
   }
}
