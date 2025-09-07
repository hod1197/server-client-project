package bgu.spl.net.impl.stomp;

import bgu.spl.net.api.MessageEncoderDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class StompEncoderDecoder implements MessageEncoderDecoder<String> {
   private byte[] bytes = new byte[1024];
   private int len = 0;

   public String decodeNextByte(byte nextByte) {
      if (nextByte == 0) {
         return this.popFrame();
      } else {
         this.pushByte(nextByte);
         return null;
      }
   }

   private void pushByte(byte nextByte) {
      if (this.len >= this.bytes.length) {
         this.bytes = Arrays.copyOf(this.bytes, this.len * 2);
      }

      this.bytes[this.len++] = nextByte;
   }

   private String popFrame() {
      String result = new String(this.bytes, 0, this.len, StandardCharsets.UTF_8);
      this.len = 0;
      return result;
   }

   public byte[] encode(String message) {
      return (message + '\u0000').getBytes();
   }
}
