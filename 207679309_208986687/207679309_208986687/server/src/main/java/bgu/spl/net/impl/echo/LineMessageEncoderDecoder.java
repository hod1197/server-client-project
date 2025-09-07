package bgu.spl.net.impl.echo;

import bgu.spl.net.api.MessageEncoderDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class LineMessageEncoderDecoder implements MessageEncoderDecoder<String> {
   private byte[] bytes = new byte[1024];
   private int len = 0;

   public String decodeNextByte(byte nextByte) {
      if (nextByte == 10) {
         return this.popString();
      } else {
         this.pushByte(nextByte);
         return null;
      }
   }

   public byte[] encode(String message) {
      return (message + "\n").getBytes();
   }

   private void pushByte(byte nextByte) {
      if (this.len >= this.bytes.length) {
         this.bytes = Arrays.copyOf(this.bytes, this.len * 2);
      }

      this.bytes[this.len++] = nextByte;
   }

   private String popString() {
      String result = new String(this.bytes, 0, this.len, StandardCharsets.UTF_8);
      this.len = 0;
      return result;
   }
}
