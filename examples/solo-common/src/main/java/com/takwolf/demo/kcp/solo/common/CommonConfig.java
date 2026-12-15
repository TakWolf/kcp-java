package com.takwolf.demo.kcp.solo.common;

import java.net.InetSocketAddress;

public interface CommonConfig {
    InetSocketAddress SERVER_ADDRESS = new InetSocketAddress("127.0.0.1", 10000);
    int CONVERSATION_ID = 1;
    int UPDATE_INTERVAL_MILLIS = 10;
    int MAX_DATAGRAM_SIZE = 1400;
}
