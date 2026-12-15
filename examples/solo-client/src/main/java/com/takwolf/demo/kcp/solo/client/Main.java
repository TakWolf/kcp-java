package com.takwolf.demo.kcp.solo.client;

import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

@Slf4j
public final class Main {
    private static final InetSocketAddress SERVER_ADDRESS = new InetSocketAddress("127.0.0.1", 10000);
    private static final int UPDATE_INTERVAL_MILLIS = 10;
    private static final int RECEIVE_BUFFER_SIZE = 2048;

    static void main() throws IOException {
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.connect(SERVER_ADDRESS);
            socket.setSoTimeout(UPDATE_INTERVAL_MILLIS);

            DatagramPacket receivePacket = new DatagramPacket(new byte[RECEIVE_BUFFER_SIZE], RECEIVE_BUFFER_SIZE);

            Thread readerThread = Thread.ofPlatform()
                    .name("console-input")
                    .daemon()
                    .start(() -> {
                        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                            while (!socket.isClosed()) {
                                String message = reader.readLine();
                                if (message == null || Objects.equals(message, "/bye") || socket.isClosed()) {
                                    break;
                                } else {
                                    byte[] data = message.getBytes(StandardCharsets.UTF_8);
                                    DatagramPacket packet = new DatagramPacket(data, data.length, SERVER_ADDRESS);
                                    socket.send(packet);
                                }
                            }
                        } catch (IOException e) {
                            log.error("Read message exception", e);
                        }
                    });

            while (readerThread.isAlive()) {
                try {
                    receivePacket.setLength(RECEIVE_BUFFER_SIZE);
                    socket.receive(receivePacket);

                    String message = new String(receivePacket.getData(), 0, receivePacket.getLength(), StandardCharsets.UTF_8);
                    log.info("Server say:\n{}", message);
                } catch (SocketTimeoutException _) {}
            }
        }
    }
}
