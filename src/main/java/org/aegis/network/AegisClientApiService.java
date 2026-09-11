package org.aegis.network;

import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;
import org.aegis.raft.NodeState;
import org.aegis.raft.RaftNode;
import org.aegis.rpc.AegisClientApiGrpc;
import org.aegis.rpc.SbeMessage;

public class AegisClientApiService extends AegisClientApiGrpc.AegisClientApiImplBase {

    private final RaftNode node;

    public AegisClientApiService(RaftNode node) {
        this.node = node;
    }

    @Override
    public void submitDag(SbeMessage request, StreamObserver<SbeMessage> responseObserver) {
        if (node.getState() != NodeState.LEADER) {
            responseObserver.onError(new IllegalStateException("Not the leader. Redirect to leader."));
            return;
        }

        try {
            long offset = node.appendLog(request.getPayload().toByteArray());
            
            // In a full implementation, we'd wait for consensus here before replying.
            // For now, return the offset as success.
            SbeMessage response = SbeMessage.newBuilder()
                    .setPayload(ByteString.copyFromUtf8(String.valueOf(offset)))
                    .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(e);
        }
    }
}
