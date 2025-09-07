package bgu.spl.net.srv;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedSelectorException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Supplier;

public class Reactor<T> implements Server<T> {
   private final int port;
   private final Supplier<MessagingProtocol<T>> protocolFactory;
   private final Supplier<MessageEncoderDecoder<T>> readerFactory;
   private final ActorThreadPool pool;
   private Selector selector;
   private Connections<T> connections;
   private int connectionIdCounter = 0;
   private Thread selectorThread;
   private final ConcurrentLinkedQueue<Runnable> selectorTasks = new ConcurrentLinkedQueue();

   public Reactor(int numThreads, int port, Supplier<MessagingProtocol<T>> protocolFactory, Supplier<MessageEncoderDecoder<T>> readerFactory) {
      this.pool = new ActorThreadPool(numThreads);
      this.port = port;
      this.protocolFactory = protocolFactory;
      this.readerFactory = readerFactory;
   }

   public void serve() {
      this.selectorThread = Thread.currentThread();

      try {
         Selector selector = Selector.open();
         Throwable f = null;

         try {
            ServerSocketChannel serverSock = ServerSocketChannel.open();
            Throwable e = null;

            try {
               this.selector = selector;
               this.connections = new ConnectionsImpl();
               serverSock.bind(new InetSocketAddress(this.port));
               serverSock.configureBlocking(false);
               serverSock.register(selector, 16);
               System.out.println("Server started");

               while(!Thread.currentThread().isInterrupted()) {
                  selector.select();
                  this.runSelectionThreadTasks();
                  Iterator iter = selector.selectedKeys().iterator();

                  while(iter.hasNext()) {
                     SelectionKey key = (SelectionKey)iter.next();
                     if (key.isValid()) {
                        if (key.isAcceptable()) {
                           this.handleAccept(serverSock, selector);
                        } else {
                           this.handleReadWrite(key);
                        }
                     }
                  }

                  selector.selectedKeys().clear();
               }
            } catch (Throwable q2) {
               e = q2;
               throw q2;
            } finally {
               if (serverSock != null) {
                  if (e != null) {
                     try {
                        serverSock.close();
                     } catch (Throwable q1) {
                        e.addSuppressed(q1);
                     }
                  } else {
                     serverSock.close();
                  }
               }

            }
         } catch (Throwable q4) {
            f = q4;
            throw q4;
         } finally {
            if (selector != null) {
               if (f != null) {
                  try {
                     selector.close();
                  } catch (Throwable q0) {
                     f.addSuppressed(q0);
                  }
               } else {
                  selector.close();
               }
            }

         }
      } catch (ClosedSelectorException q6) {
      } catch (IOException q7) {
         q7.printStackTrace();
      }

      System.out.println("server closed!!!");
      this.pool.shutdown();
   }

   void updateInterestedOps(SocketChannel chan, int ops) {
      SelectionKey key = chan.keyFor(this.selector);
      if (Thread.currentThread() == this.selectorThread) {
         key.interestOps(ops);
      } else {
         this.selectorTasks.add(() -> {
            key.interestOps(ops);
         });
         this.selector.wakeup();
      }

   }

   private void handleAccept(ServerSocketChannel serverChan, Selector selector) throws IOException {
      SocketChannel clientChan = serverChan.accept();
      clientChan.configureBlocking(false);
      NonBlockingConnectionHandler<T> handler = new NonBlockingConnectionHandler((MessageEncoderDecoder)this.readerFactory.get(), (MessagingProtocol)this.protocolFactory.get(), clientChan, this);
      this.pool.submit(handler, () -> {
         handler.getProtocol().start(this.connectionIdCounter, this.connections);
         this.connections.addConnectionHandler(handler, this.connectionIdCounter);
      });
      ++this.connectionIdCounter;
      clientChan.register(selector, 1, handler);
   }

   private void handleReadWrite(SelectionKey key) {
      NonBlockingConnectionHandler<T> handler = (NonBlockingConnectionHandler)key.attachment();
      if (key.isReadable()) {
         Runnable task = handler.continueRead();
         if (task != null) {
            this.pool.submit(handler, task);
         }
      }

      if (key.isValid() && key.isWritable()) {
         handler.continueWrite();
      }

   }

   private void runSelectionThreadTasks() {
      while(!this.selectorTasks.isEmpty()) {
         ((Runnable)this.selectorTasks.remove()).run();
      }

   }

   public void close() throws IOException {
      this.selector.close();
   }
}
