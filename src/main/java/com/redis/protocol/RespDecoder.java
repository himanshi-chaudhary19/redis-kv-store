package com.redis.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;

public class RespDecoder extends ByteToMessageDecoder {

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        // Need at least one byte to determine message type
        if (in.readableBytes() < 1) return;

        // All Redis commands arrive as arrays: *3\r\n$3\r\nSET\r\n...
        byte type = in.getByte(in.readerIndex());
        if (type != '*') {
            ctx.close();
            return;
        }

        // Mark current position so we can reset if we don't have enough bytes yet
        in.markReaderIndex();

        in.skipBytes(1);  // skip '*'

        int arrayLength = readInt(in);
        if (arrayLength == -1) {
            in.resetReaderIndex();
            return;  // not enough bytes yet
        }

        String[] command = new String[arrayLength];

        for (int i = 0; i < arrayLength; i++) {
            // Each element is a bulk string: $6\r\nfoobar\r\n
            if (in.readableBytes() < 1) {
                in.resetReaderIndex();
                return;
            }

            byte bulkType = in.readByte();
            if (bulkType != '$') {
                ctx.close();
                return;
            }

            int strLength = readInt(in);
            if (strLength == -1) {
                in.resetReaderIndex();
                return;  // not enough bytes yet
            }

            // Check we have the full string + \r\n
            if (in.readableBytes() < strLength + 2) {
                in.resetReaderIndex();
                return;
            }

            byte[] bytes = new byte[strLength];
            in.readBytes(bytes);
            in.skipBytes(2);  // skip \r\n after the string

            command[i] = new String(bytes);
        }

        out.add(command);  // passes String[] to CommandHandler
    }

    // Reads digits until \r\n and returns the integer.
    // Returns -1 if \r\n not found yet (not enough bytes).
    private int readInt(ByteBuf in) {
        int startIndex = in.readerIndex();

        while (in.readableBytes() > 0) {
            byte b = in.readByte();
            if (b == '\r') {
                if (in.readableBytes() < 1) {
                    in.readerIndex(startIndex);
                    return -1;
                }
                in.skipBytes(1);  // skip \n

                // Parse the integer from startIndex to current position - 2
                int endIndex = in.readerIndex() - 2;
                byte[] numBytes = new byte[endIndex - startIndex];
                in.getBytes(startIndex, numBytes);
                return Integer.parseInt(new String(numBytes));
            }
        }

        // Didn't find \r\n — not enough bytes yet
        in.readerIndex(startIndex);
        return -1;
    }
}
