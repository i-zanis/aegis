package org.aegis.raft;

import org.aegis.network.AegisClient;
import com.google.protobuf.ByteString;
import org.aegis.rpc.SbeMessage;
import org.aegis.rpc.AegisClientApiGrpc;
import org.aegis.network.AegisServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class RaftClusterTest {

    private final List<AegisServer> servers = new ArrayList<>();
    private final List<RaftNode> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() throws InterruptedException {
        for (RaftNode node : nodes) {
            node.stop();
        }
        for (AegisServer server : servers) {
            server.stop();
        }
    }

    @Test
    void testLeaderElection() throws IOException, InterruptedException {
        int[] ports = { 8081, 8082, 8083 };
        
        // Initialize clients mapping
        List<List<AegisClient>> peerClients = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            peerClients.add(new ArrayList<>());
        }

        // Setup connections
        for (int i = 0; i < 3; i++) {
            for (int j = 0; j < 3; j++) {
                if (i != j) {
                    peerClients.get(i).add(new AegisClient("localhost", ports[j]));
                }
            }
        }

        // Initialize Nodes and Servers
        for (int i = 0; i < 3; i++) {
            Path tempDir = Files.createTempDirectory("raft-test-" + i);
            RaftNode node = new RaftNode(i, peerClients.get(i), tempDir);
            AegisServer server = new AegisServer(ports[i], node);
            server.start();
            nodes.add(node);
            servers.add(server);
        }

        // Start Raft Nodes
        for (RaftNode node : nodes) {
            node.start();
        }

        // Wait for election
        boolean leaderElected = false;
        for (int i = 0; i < 50; i++) {
            Thread.sleep(100);
            for (RaftNode node : nodes) {
                if (node.getState() == NodeState.LEADER) {
                    leaderElected = true;
                    break;
                }
            }
            if (leaderElected) break;
        }

        assertThat(leaderElected).as("A leader should be elected within the timeout").isTrue();
        
        // Wait to verify heartbeats are sent (leader stays leader)
        Thread.sleep(1000);
        
        int leaderCount = 0;
        for (RaftNode node : nodes) {
            if (node.getState() == NodeState.LEADER) {
                leaderCount++;
            }
        }
        assertThat(leaderCount).as("Should still have a leader due to heartbeats").isGreaterThanOrEqualTo(1);
        
        // Find the leader and submit a DAG
        int leaderPort = -1;
        for (int i = 0; i < nodes.size(); i++) {
            if (nodes.get(i).getState() == NodeState.LEADER) {
                leaderPort = ports[i];
                break;
            }
        }
        
        assertThat(leaderPort).isNotEqualTo(-1);
        
        // Send submit request
        io.grpc.ManagedChannel channel = io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress("localhost", leaderPort)
                .usePlaintext()
                .build();
                
        AegisClientApiGrpc.AegisClientApiBlockingStub clientStub = AegisClientApiGrpc.newBlockingStub(channel);
        
        SbeMessage req = SbeMessage.newBuilder()
                .setPayload(ByteString.copyFromUtf8("test payload"))
                .build();
                
        SbeMessage res = clientStub.submitDag(req);
        
        assertThat(res.getPayload().size()).isGreaterThan(0);
        
        // Wait for followers to replicate and advance commit index
        Thread.sleep(300);
        
        for (RaftNode node : nodes) {
            assertThat(node.getLog().getLastIndex())
                    .as("Node " + node.getNodeId() + " should have replicated entry")
                    .isGreaterThanOrEqualTo(1);
            byte[] replicatedPayload = node.getLog().readPayload(1);
            assertThat(new String(replicatedPayload, StandardCharsets.UTF_8)).isEqualTo("test payload");
        }

        channel.shutdown();
    }
}
