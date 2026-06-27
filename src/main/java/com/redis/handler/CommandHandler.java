package com.redis.handler;

import com.redis.protocol.RespEncoder.ErrorResponse;
import com.redis.protocol.RespEncoder.OkResponse;
import com.redis.store.RedisStore;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CommandHandler extends ChannelInboundHandlerAdapter {

    private static final Logger log = LoggerFactory.getLogger(CommandHandler.class);

    private final RedisStore store;

    public CommandHandler(RedisStore store) {
        this.store = store;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        String[] command = (String[]) msg;
        if (command.length == 0) {
            ctx.writeAndFlush(new ErrorResponse("ERR empty command"));
            return;
        }

        String cmd = command[0].toUpperCase();
        Object response;

        try {
            response = switch (cmd) {
                case "PING"     -> handlePing(command);
                case "SET"      -> handleSet(command);
                case "GET"      -> handleGet(command);
                case "DEL"      -> handleDel(command);
                case "EXISTS"   -> handleExists(command);
                case "TTL"      -> handleTtl(command);
                case "EXPIRE"   -> handleExpire(command);
                case "PERSIST"  -> handlePersist(command);
                case "DBSIZE"   -> (long) store.size();
                case "FLUSHALL" -> { store.flushAll(); yield OkResponse.INSTANCE; }
                default         -> new ErrorResponse("ERR unknown command '" + cmd + "'");
            };
        } catch (Exception e) {
            log.error("Error executing command {}", cmd, e);
            response = new ErrorResponse("ERR " + e.getMessage());
        }

        ctx.writeAndFlush(response);
    }

    // PING → PONG  (or PING "hello" → "hello")
    private Object handlePing(String[] cmd) {
        return cmd.length > 1 ? cmd[1] : "PONG";
    }

    // SET key value [EX seconds]
    private Object handleSet(String[] cmd) {
        if (cmd.length < 3) return new ErrorResponse("ERR wrong number of arguments for 'SET'");

        if (cmd.length == 5 && cmd[3].equalsIgnoreCase("EX")) {
            long seconds = Long.parseLong(cmd[4]);
            store.setWithExpiry(cmd[1], cmd[2], seconds);
        } else {
            store.set(cmd[1], cmd[2]);
        }
        return OkResponse.INSTANCE;
    }

    // GET key
    private Object handleGet(String[] cmd) {
        if (cmd.length < 2) return new ErrorResponse("ERR wrong number of arguments for 'GET'");
        return store.get(cmd[1]);  // null → RespEncoder sends $-1\r\n
    }

    // DEL key
    private Object handleDel(String[] cmd) {
        if (cmd.length < 2) return new ErrorResponse("ERR wrong number of arguments for 'DEL'");
        return store.delete(cmd[1]) ? 1L : 0L;
    }

    // EXISTS key
    private Object handleExists(String[] cmd) {
        if (cmd.length < 2) return new ErrorResponse("ERR wrong number of arguments for 'EXISTS'");
        return store.exists(cmd[1]) ? 1L : 0L;
    }

    // TTL key
    private Object handleTtl(String[] cmd) {
        if (cmd.length < 2) return new ErrorResponse("ERR wrong number of arguments for 'TTL'");
        return store.ttl(cmd[1]);
    }

    // EXPIRE key seconds
    private Object handleExpire(String[] cmd) {
        if (cmd.length < 3) return new ErrorResponse("ERR wrong number of arguments for 'EXPIRE'");
        return store.expire(cmd[1], Long.parseLong(cmd[2])) ? 1L : 0L;
    }

    // PERSIST key
    private Object handlePersist(String[] cmd) {
        if (cmd.length < 2) return new ErrorResponse("ERR wrong number of arguments for 'PERSIST'");
        return store.persist(cmd[1]) ? 1L : 0L;
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Channel error", cause);
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        log.debug("Client disconnected: {}", ctx.channel().remoteAddress());
    }
}
