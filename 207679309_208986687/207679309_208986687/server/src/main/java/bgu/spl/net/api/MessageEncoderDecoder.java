package bgu.spl.net.api;

public interface MessageEncoderDecoder<T> {
   T decodeNextByte(byte var1);

   byte[] encode(T var1);
}
