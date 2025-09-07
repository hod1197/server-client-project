package bgu.spl.net.impl.stomp.Frames;

import bgu.spl.net.srv.Connections;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;

public abstract class Frame {
   protected final ConcurrentHashMap<String, String> headers;
   protected final String body;
   protected final Connections<String> connections;
   protected final int connectionId;

   Frame(Map<String, String> headers, String body, Connections<String> connections, int connectionId) {
                                                                         //constructor
      this.body = body;
      this.headers = new ConcurrentHashMap(headers);
      this.connections = connections;
      this.connectionId = connectionId;
   }

   public String toString() {
      String msg = "";
      msg = msg + this.getCommand() + "\n";

      Entry entry;
      for(Iterator iter = this.headers.entrySet().iterator(); iter.hasNext(); msg = msg + (String)entry.getKey() + ":" + (String)entry.getValue() + "\n") {
         entry = (Entry)iter.next();
      }

      msg = msg + "\n";
      msg = msg + this.body;
      return msg;
   }

   public abstract void process();

   public abstract String getCommand();
}