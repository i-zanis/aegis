package org.aegis.network;

import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;
import org.aegis.raft.RaftNode;
import org.aegis.rpc.AegisRaftGrpc;
import org.aegis.rpc.SbeMessage;
import org.agrona.concurrent.UnsafeBuffer;
import org.aegis.sbe.*;

import java.nio.ByteBuffer;

public class AegisRaftService extends AegisRaftGrpc.AegisRaftImplBase {

    private final RaftNode node;
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final RequestVoteRequestDecoder requestVoteDecoder = new RequestVoteRequestDecoder();
    private final RequestVoteResponseEncoder requestVoteEncoder = new RequestVoteResponseEncoder();
    private final AppendEntriesRequestDecoder appendEntriesDecoder = new AppendEntriesRequestDecoder();
    private final AppendEntriesResponseEncoder appendEntriesEncoder = new AppendEntriesResponseEncoder();

    public AegisRaftService(RaftNode raftNode) {
        node = raftNode;
    }

    @Override
    public void requestVote(SbeMessage request, StreamObserver<SbeMessage> responseObserver) {
        byte[] payload = request.getPayload().toByteArray();
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        
        headerDecoder.wrap(buffer, 0);
        int templateId = headerDecoder.templateId();
        
        if (templateId != RequestVoteRequestDecoder.TEMPLATE_ID) {
            responseObserver.onError(new IllegalArgumentException("Expected RequestVoteRequest"));
            return;
        }

        requestVoteDecoder.wrap(
                buffer,
                headerDecoder.encodedLength(),
                headerDecoder.blockLength(),
                headerDecoder.version()
        );

        long term = requestVoteDecoder.term();
        long candidateId = requestVoteDecoder.candidateId();
        // Ignoring log index for now

        boolean voteGranted = false;
        
        synchronized (node) {
            if (term > node.getCurrentTerm()) {
                node.stepDown(term);
            }
            
            if (term == node.getCurrentTerm()) {
                int votedFor = node.getVotedFor();
                if (votedFor == -1 || votedFor == candidateId) {
                    node.voteFor((int) candidateId);
                    voteGranted = true;
                }
            }
        }

        // Encode Response
        ByteBuffer outBuffer = ByteBuffer.allocateDirect(128);
        UnsafeBuffer outUnsafeBuffer = new UnsafeBuffer(outBuffer);
        
        requestVoteEncoder.wrapAndApplyHeader(outUnsafeBuffer, 0, headerEncoder)
                .term(node.getCurrentTerm())
                .voteGranted((short) (voteGranted ? 1 : 0));

        byte[] outBytes = new byte[headerEncoder.encodedLength() + requestVoteEncoder.encodedLength()];
        outUnsafeBuffer.getBytes(0, outBytes);

        SbeMessage response = SbeMessage.newBuilder()
                .setPayload(ByteString.copyFrom(outBytes))
                .build();
                
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void appendEntries(SbeMessage request, StreamObserver<SbeMessage> responseObserver) {
        byte[] payload = request.getPayload().toByteArray();
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        
        headerDecoder.wrap(buffer, 0);
        int templateId = headerDecoder.templateId();
        
        if (templateId != AppendEntriesRequestDecoder.TEMPLATE_ID) {
            responseObserver.onError(new IllegalArgumentException("Expected AppendEntriesRequest"));
            return;
        }

        appendEntriesDecoder.wrap(
                buffer,
                headerDecoder.encodedLength(),
                headerDecoder.blockLength(),
                headerDecoder.version()
        );

        long term = appendEntriesDecoder.term();
        long leaderId = appendEntriesDecoder.leaderId();
        
        boolean success = false;
        
        synchronized (node) {
            if (term >= node.getCurrentTerm()) {
                if (term > node.getCurrentTerm()) {
                    node.stepDown(term);
                }
                node.resetHeartbeat();
                success = true;
            }
        }

        // Encode Response
        ByteBuffer outBuffer = ByteBuffer.allocateDirect(128);
        UnsafeBuffer outUnsafeBuffer = new UnsafeBuffer(outBuffer);
        
        appendEntriesEncoder.wrapAndApplyHeader(outUnsafeBuffer, 0, headerEncoder)
                .term(node.getCurrentTerm())
                .success((short) (success ? 1 : 0))
                .matchIndex(0); // placeholder

        byte[] outBytes = new byte[headerEncoder.encodedLength() + appendEntriesEncoder.encodedLength()];
        outUnsafeBuffer.getBytes(0, outBytes);

        SbeMessage response = SbeMessage.newBuilder()
                .setPayload(ByteString.copyFrom(outBytes))
                .build();
                
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
