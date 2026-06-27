package com.redis.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

public class RespEncoder extends MessageToByteEncoder<Object> {

    private static final byte[] NULL_BULK_STRING = "$-1\r\n".getBytes();
    private static final byte[] OK               = "+OK\r\n".getBytes();
    private static final byte[] EMPTY_ARRAY      = "*0\r\n".getBytes();

    @Override
    protected void encode(ChannelHandlerContext ctx, Object msg, ByteBuf out) {
        if (msg == null) {
            // Null bulk string — key not found
            out.writeBytes(NULL_BULK_STRING);

        } else if (msg instanceof OkResponse) {
            // Simple string +OK
            out.writeBytes(OK);

        } else if (msg instanceof String) {
            // Bulk string: $6\r\nfoobar\r\n
            String s = (String) msg;
            out.writeByte('$');
            writeIntCrLf(out, s.length());
            out.writeBytes(s.getBytes());
            out.writeByte('\r');
            out.writeByte('\n');

        } else if (msg instanceof Long) {
            // Integer: :42\r\n
            out.writeByte(':');
            writeIntCrLf(out, ((Long) msg).intValue());

        } else if (msg instanceof Integer) {
            out.writeByte(':');
            writeIntCrLf(out, (Integer) msg);

        } else if (msg instanceof ErrorResponse) {
            // Error: -ERR message\r\n
            String error = "-" + ((ErrorResponse) msg).message + "\r\n";
            out.writeBytes(error.getBytes());

        } else if (msg instanceof String[]) {
            // Array of bulk strings — used for multi-value responses
            String[] arr = (String[]) msg;
            out.writeByte('*');
            writeIntCrLf(out, arr.length);
            for (String s : arr) {
                out.writeByte('$');
                writeIntCrLf(out, s.length());
                out.writeBytes(s.getBytes());
                out.writeByte('\r');
                out.writeByte('\n');
            }
        }
    }

    private void writeIntCrLf(ByteBuf out, int value) {
        out.writeBytes((value + "\r\n").getBytes());
    }

    // Marker class for +OK responses
    public static final class OkResponse {
        public static final OkResponse INSTANCE = new OkResponse();
        private OkResponse() {}
    }

    // Wrapper for error messages
    public static final class ErrorResponse {
        public final String message;
        public ErrorResponse(String message) {
            this.message = message;
        }
    }
}
