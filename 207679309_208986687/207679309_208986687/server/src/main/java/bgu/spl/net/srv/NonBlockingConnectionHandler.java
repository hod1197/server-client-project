package bgu.spl.net.srv;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

public class NonBlockingConnectionHandler<T> implements ConnectionHandler<T> {
   private static final int BUFFER_ALLOCATION_SIZE = 8192;
   private static final ConcurrentLinkedQueue<ByteBuffer> BUFFER_POOL = new ConcurrentLinkedQueue();
   private final MessagingProtocol<T> protocol;
   private final MessageEncoderDecoder<T> encdec;
   private final Queue<ByteBuffer> writeQueue = new ConcurrentLinkedQueue();
   private final SocketChannel chan;
   private final Reactor reactor;
   private User<T> user = null;

   public NonBlockingConnectionHandler(MessageEncoderDecoder<T> reader, MessagingProtocol<T> protocol, SocketChannel chan, Reactor reactor) {
      this.chan = chan;
      this.encdec = reader;
      this.protocol = protocol;
      this.reactor = reactor;
   }

   public Runnable continueRead() {
      ByteBuffer buf = leaseBuffer();
      boolean success = false;

      try {
         success = this.chan.read(buf) != -1;
      } catch (IOException e) {
         e.printStackTrace();
      }

      if (success) {
         buf.flip();
         return () -> {
            try {
               while(buf.hasRemaining()) {
                  T nextMessage = this.encdec.decodeNextByte(buf.get());
                  if (nextMessage != null) {
                     this.protocol.process(nextMessage);
                  }
               }
            } finally {
               releaseBuffer(buf);
            }

         };
      } else {
         releaseBuffer(buf);
         this.close();
         return null;
      }
   }

   public void close() {
      try {
         this.chan.close();
      } catch (IOException f) {
         f.printStackTrace();
      }

   }

   public boolean isClosed() {
      return !this.chan.isOpen();
   }

   public void continueWrite() {
      while(!this.writeQueue.isEmpty()) {
         try {
            ByteBuffer top = (ByteBuffer)this.writeQueue.peek();
            this.chan.write(top);
            if (top.hasRemaining()) {
               return;
            }

            this.writeQueue.remove();
         } catch (IOException f) {
            f.printStackTrace();
            this.close();
         }
      }

      if (this.writeQueue.isEmpty()) {
         if (this.protocol.shouldTerminate()) {
            this.close();
         } else {
            this.reactor.updateInterestedOps(this.chan, 1);
         }
      }

   }

   private static ByteBuffer leaseBuffer() {
      ByteBuffer buff = (ByteBuffer)BUFFER_POOL.poll();
      if (buff == null) {
         return ByteBuffer.allocateDirect(8192);
      } else {
         buff.clear();
         return buff;
      }
   }

   private static void releaseBuffer(ByteBuffer buff) {
      BUFFER_POOL.add(buff);
   }

   public void send(T msg) {
      this.writeQueue.add(ByteBuffer.wrap(this.encdec.encode(msg)));
      this.reactor.updateInterestedOps(this.chan, 5);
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
