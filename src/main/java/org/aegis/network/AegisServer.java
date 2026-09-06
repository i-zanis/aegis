package org.aegis.network;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;

import java.io.IOException;
import java.net.InetSocketAddress;
import org.aegis.raft.RaftNode;

public class AegisServer {
    private final Server server;

    public AegisServer(int port, RaftNode node) {
        server = NettyServerBuilder.forAddress(new InetSocketAddress(port))
                .addService(new AegisRaftService(node))
                .addService(new AegisClientApiService(node))
                .build();
    }

    public void start() throws IOException {
        server.start();
        Runtime.getRuntime().addShutdownHook(new Thread(this::stop));
    }

    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }
}