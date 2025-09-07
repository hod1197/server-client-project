package bgu.spl.net.srv;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import java.io.Closeable;
import java.util.function.Supplier;

public interface Server<T> extends Closeable {
   void serve();

   static <T> Server<T> threadPerClient(int port, Supplier<MessagingProtocol<T>> protocolFactory, Supplier<MessageEncoderDecoder<T>> encoderDecoderFactory) {
      return new BaseServer<T>(port, protocolFactory, encoderDecoderFactory) {
         protected void execute(BlockingConnectionHandler<T> handler) {
            (new Thread(handler)).start();
         }
      };
   }

   static <T> Server<T> reactor(int nthreads, int port, Supplier<MessagingProtocol<T>> protocolFactory, Supplier<MessageEncoderDecoder<T>> encoderDecoderFactory) {
      return new Reactor(nthreads, port, protocolFactory, encoderDecoderFactory);
   }
}
