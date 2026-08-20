package org.aegis.network;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.aegis.rpc.AegisRaftGrpc;
import org.aegis.rpc.AegisClientApiGrpc;

public class AegisClient {
    private final ManagedChannel channel;
    private final AegisRaftGrpc.AegisRaftBlockingStub raftStub;
    private final AegisClientApiGrpc.AegisClientApiBlockingStub clientStub;

    public AegisClient(String host, int port) {
        this.channel = NettyChannelBuilder.forAddress(host, port)
                .usePlaintext() // No TLS for internal cluster
                .build();
        this.raftStub = AegisRaftGrpc.newBlockingStub(channel);
        this.clientStub = AegisClientApiGrpc.newBlockingStub(channel);
    }

    public void shutdown() {
        channel.shutdown();
    }

    public AegisRaftGrpc.AegisRaftBlockingStub getRaftStub() {
        return raftStub;
    }

    public AegisClientApiGrpc.AegisClientApiBlockingStub getClientStub() {
        return clientStub;
    }
}