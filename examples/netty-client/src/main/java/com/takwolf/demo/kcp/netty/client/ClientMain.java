package com.takwolf.demo.kcp.netty.client;

import com.takwolf.demo.kcp.netty.client.handler.ClientHandler;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.DatagramChannel;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.logging.ByteBufFormat;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

@Slf4j
public final class ClientMain {
    private static final InetSocketAddress SERVER_ADDRESS = new InetSocketAddress("127.0.0.1", 10000);

    static void main() throws InterruptedException {
        EventLoopGroup ioGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());

        try {
            Bootstrap bootstrap = new Bootstrap()
                    .group(ioGroup)
                    .channel(NioDatagramChannel.class)
                    .handler(new ChannelInitializer<DatagramChannel>() {
                        @Override
                        protected void initChannel(DatagramChannel channel) {
                            channel.pipeline()
                                    .addLast(new LoggingHandler("UDP", LogLevel.INFO, ByteBufFormat.SIMPLE))
                                    .addLast(new ClientHandler());
                        }
                    });

            Channel channel = bootstrap.connect(SERVER_ADDRESS).sync().channel();

            Thread.ofPlatform()
                    .name("console-input")
                    .daemon()
                    .start(() -> {
                        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                            while (channel.isActive()) {
                                String message = reader.readLine();
                                if (message == null || Objects.equals(message, "/bye") || !channel.isActive()) {
                                    break;
                                } else {
                                    ByteBuf content = Unpooled.copiedBuffer(message.getBytes(StandardCharsets.UTF_8));
                                    DatagramPacket packet = new DatagramPacket(content, SERVER_ADDRESS);
                                    channel.writeAndFlush(packet);
                                }
                            }
                        } catch (IOException e) {
                            log.error("Read message exception", e);
                        } finally {
                            channel.close();
                        }
                    });

            channel.closeFuture().sync();
        } finally {
            ioGroup.shutdownGracefully().sync();
        }
    }
}
