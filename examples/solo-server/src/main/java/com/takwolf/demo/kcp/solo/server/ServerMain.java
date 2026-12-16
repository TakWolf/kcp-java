package com.takwolf.demo.kcp.solo.server;

import com.takwolf.demo.kcp.solo.common.CommonConfig;
import com.takwolf.demo.kcp.solo.common.DatagramKcpOutput;
import com.takwolf.kcp.*;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

@Slf4j
public final class ServerMain {
    static void main() throws IOException {
        try (DatagramSocket socket = new DatagramSocket(CommonConfig.SERVER_ADDRESS.getPort())) {
            socket.setSoTimeout(CommonConfig.UPDATE_INTERVAL_MILLIS);

            DatagramKcpOutput kcpOutput = new DatagramKcpOutput(socket, null);
            try (Kcp kcp = new Kcp(CommonConfig.CONVERSATION_ID, kcpOutput)) {
                kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, CommonConfig.UPDATE_INTERVAL_MILLIS, 2, false);

                log.info("Server started: conversationId = {} port = {}", Integer.toUnsignedString(kcp.getConversationId()), CommonConfig.SERVER_ADDRESS.getPort());

                byte[] receiveData = new byte[CommonConfig.MAX_DATAGRAM_SIZE + 1];
                DatagramPacket receivePacket = new DatagramPacket(receiveData, receiveData.length);
                KcpBuffer receiveView = NioKcpBuffer.wrap(receiveData);

                int startTime = (int) (System.nanoTime() / 1_000_000L);

                while (true) {
                    try {
                        receivePacket.setLength(receiveData.length);
                        socket.receive(receivePacket);

                        int offset = receivePacket.getOffset();
                        int length = receivePacket.getLength();
                        if (length >= Kcp.HEADER_SIZE && length <= CommonConfig.MAX_DATAGRAM_SIZE && receiveView.getIntLE(offset) == kcp.getConversationId()) {
                            kcp.input(receiveView, offset, length);

                            SocketAddress remoteAddress = receivePacket.getSocketAddress();
                            kcpOutput.setRemoteAddress(remoteAddress);
                        }
                    } catch (SocketTimeoutException _) {}

                    {
                        int size;
                        while ((size = kcp.peekSize()) >= 0) {
                            byte[] data = new byte[size];
                            kcp.receive(data);
                            String message = new String(data, StandardCharsets.UTF_8);
                            log.info("{} Client say:\n{}", kcpOutput.getRemoteAddress(), message);

                            String echoMessage = "Server echo -> " + message;
                            kcp.send(echoMessage.getBytes(StandardCharsets.UTF_8));
                        }
                    }

                    {
                        int now = (int) (System.nanoTime() / 1_000_000L) - startTime;
                        kcp.update(now);
                    }
                }
            }
        }
    }
}
