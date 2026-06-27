package com.redis.server;

import com.redis.handler.CommandHandler;
import com.redis.protocol.RespDecoder;
import com.redis.protocol.RespEncoder;
import com.redis.store.RedisStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RedisServer {

    private static final Logger log = LoggerFactory.getLogger(RedisServer.class);
    private static final int PORT = 6379;

    public static void main(String[] args) throws InterruptedException {
        // One shared store — all clients read/write the same data
        RedisStore store = new RedisStore();

        // One shared encoder — stateless so safe to reuse across clients
        RespEncoder encoder = new RespEncoder();

        // Boss: 1 thread, only accepts new connections
        // Worker: default threads (2x CPU cores), handles actual data
        EventLoopGroup bossGroup   = new NioEventLoopGroup(1);
        EventLoopGroup workerGroup = new NioEventLoopGroup();

        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        // This runs once per new client connection
                        // Each client gets its own decoder and handler (they are stateful)
                        ch.pipeline().addLast(
                            new RespDecoder(),           // bytes → String[]
                            new CommandHandler(store),   // String[] → response object
                            encoder                      // response object → bytes
                        );
                    }
                });

            ChannelFuture future = bootstrap.bind(PORT).sync();
            log.info("Redis server started on port {}", PORT);
            log.info("Connect with: redis-cli -p {}", PORT);

            // Block until server is shut down
            future.channel().closeFuture().sync();

        } finally {
            bossGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();
            log.info("Server shut down");
        }
    }
}
