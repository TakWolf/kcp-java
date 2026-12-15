package com.takwolf.demo.kcp.solo.common;

import com.takwolf.kcp.KcpBuffer;
import com.takwolf.kcp.KcpOutput;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketAddress;
import java.util.Objects;

@Getter
@Setter
@AllArgsConstructor
public final class DatagramKcpOutput implements KcpOutput {
    private final DatagramSocket socket;
    @Nullable private SocketAddress remoteAddress;

    @Override
    public void write(KcpBuffer buffer, int offset, int length) {
        Objects.requireNonNull(remoteAddress, "remoteAddress");
        try {
            if (buffer.hasArray()) {
                socket.send(new DatagramPacket(buffer.array(), buffer.arrayOffset() + offset, length, remoteAddress));
            } else {
                byte[] data = new byte[length];
                buffer.copyTo(offset, data, 0, length);
                socket.send(new DatagramPacket(data, data.length, remoteAddress));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
