package com.takwolf.demo.kcp.netty.server.handler;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.DatagramPacket;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;

@Slf4j
public class ServerHandler extends SimpleChannelInboundHandler<DatagramPacket> {
    @Override
    protected void channelRead0(ChannelHandlerContext context, DatagramPacket packet) {
        ByteBuf content = packet.content();
        String message = content.toString(StandardCharsets.UTF_8);
        log.info("{} {} say:\n{}", context.channel(), packet.sender(), message);

        String echoMessage = "Server echo -> " + message;
        ByteBuf echoContent = Unpooled.copiedBuffer(echoMessage, StandardCharsets.UTF_8);
        DatagramPacket echoPacket = new DatagramPacket(echoContent, packet.sender());
        context.writeAndFlush(echoPacket);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
        log.error("{} Channel exception", context.channel(), cause);
        context.close();
    }
}
