package bgu.spl.net.impl.echo;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.Socket;

public class EchoClient {
   public static void main(String[] args) throws IOException {
      if (args.length == 0) {
         args = new String[]{"localhost", "hello"};
      }

      if (args.length < 2) {
         System.out.println("you must supply two arguments: host, message");
         System.exit(1);
      }

      Socket sock = new Socket(args[0], 7777);
      Throwable f = null;

      try {
         BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream()));
         Throwable e = null;

         try {
            BufferedWriter out = new BufferedWriter(new OutputStreamWriter(sock.getOutputStream()));
            Throwable k = null;

            try {
               System.out.println("sending message to server");
               out.write(args[1]);
               out.newLine();
               out.flush();
               System.out.println("awaiting response");
               String line = in.readLine();
               System.out.println("message from server: " + line);
            } catch (Throwable var50) {
               k = var50;
               throw var50;
            } finally {
               if (out != null) {
                  if (k != null) {
                     try {
                        out.close();
                     } catch (Throwable e9) {
                        k.addSuppressed(e9);
                     }
                  } else {
                     out.close();
                  }
               }

            }
         } catch (Throwable var52) {
            e = var52;
            throw var52;
         } finally {
            if (in != null) {
               if (e != null) {
                  try {
                     in.close();
                  } catch (Throwable e8) {
                     e.addSuppressed(e8);
                  }
               } else {
                  in.close();
               }
            }

         }
      } catch (Throwable var54) {
         f = var54;
         throw var54;
      } finally {
         if (sock != null) {
            if (f != null) {
               try {
                  sock.close();
               } catch (Throwable e7) {
                  f.addSuppressed(e7);
               }
            } else {
               sock.close();
            }
         }

      }

   }
}
