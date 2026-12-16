package com.takwolf.demo.kcp.solo.client;

import com.takwolf.demo.kcp.solo.common.CommonConfig;
import com.takwolf.demo.kcp.solo.common.DatagramKcpOutput;
import com.takwolf.kcp.*;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

@Slf4j
public final class ClientMain {
    static void main() throws IOException {
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.connect(CommonConfig.SERVER_ADDRESS);
            socket.setSoTimeout(CommonConfig.UPDATE_INTERVAL_MILLIS);

            try (Kcp kcp = new Kcp(CommonConfig.CONVERSATION_ID, new DatagramKcpOutput(socket, CommonConfig.SERVER_ADDRESS))) {
                kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, CommonConfig.UPDATE_INTERVAL_MILLIS, 2, false);

                log.info("Client started: conversationId = {} remote = {}", Integer.toUnsignedString(kcp.getConversationId()), CommonConfig.SERVER_ADDRESS);

                BlockingQueue<String> messages = new ArrayBlockingQueue<>(64);

                Thread readerThread = Thread.ofPlatform()
                        .name("console-input")
                        .daemon()
                        .start(() -> {
                            try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                                while (!socket.isClosed()) {
                                    String message = reader.readLine();
                                    if (message == null || Objects.equals(message, "/bye") || socket.isClosed()) {
                                        break;
                                    }
                                    messages.put(message);
                                }
                            } catch (IOException e) {
                                log.error("Read message exception", e);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });

                byte[] receiveData = new byte[CommonConfig.MAX_DATAGRAM_SIZE + 1];
                DatagramPacket receivePacket = new DatagramPacket(receiveData, receiveData.length);
                KcpBuffer receiveView = NioKcpBuffer.wrap(receiveData);

                int startTime = (int) (System.nanoTime() / 1_000_000L);

                while (readerThread.isAlive()) {
                    {
                        String message;
                        while ((message = messages.poll()) != null) {
                            kcp.send(message.getBytes(StandardCharsets.UTF_8));
                        }
                    }

                    try {
                        receivePacket.setLength(receiveData.length);
                        socket.receive(receivePacket);

                        int offset = receivePacket.getOffset();
                        int length = receivePacket.getLength();
                        if (length >= Kcp.HEADER_SIZE && length <= CommonConfig.MAX_DATAGRAM_SIZE && receiveView.getIntLE(offset) == kcp.getConversationId()) {
                            kcp.input(receiveView, offset, length);
                        }
                    } catch (SocketTimeoutException _) {}

                    {
                        int size;
                        while ((size = kcp.peekSize()) >= 0) {
                            byte[] data = new byte[size];
                            kcp.receive(data);
                            String message = new String(data, StandardCharsets.UTF_8);
                            log.info("Server say:\n{}", message);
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
