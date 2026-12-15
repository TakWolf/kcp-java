package com.takwolf.demo.kcp.solo.server;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

@Slf4j
public final class Main {
    private static final int PORT = 10000;
    private static final int UPDATE_INTERVAL_MILLIS = 10;
    private static final int RECEIVE_BUFFER_SIZE = 2048;


    static void main() throws IOException {
        try (DatagramSocket socket = new DatagramSocket(PORT)) {
            socket.setSoTimeout(UPDATE_INTERVAL_MILLIS);

            DatagramPacket receivePacket = new DatagramPacket(new byte[RECEIVE_BUFFER_SIZE], RECEIVE_BUFFER_SIZE);

            while (true) {
                try {
                    receivePacket.setLength(RECEIVE_BUFFER_SIZE);
                    socket.receive(receivePacket);

                    String message = new String(receivePacket.getData(), 0, receivePacket.getLength(), StandardCharsets.UTF_8);
                    log.info("{} say:\n{}", receivePacket.getSocketAddress(), message);

                    String echoMessage = "Server echo -> " + message;
                    byte[] echoData = echoMessage.getBytes(StandardCharsets.UTF_8);
                    DatagramPacket echoPacket = new DatagramPacket(echoData, echoData.length, receivePacket.getSocketAddress());
                    socket.send(echoPacket);
                } catch (SocketTimeoutException _) {}
            }
        }
    }
}
