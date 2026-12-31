package org.aegis.raft;

import com.google.protobuf.ByteString;
import org.aegis.network.AegisClient;
import org.aegis.rpc.SbeMessage;
import org.aegis.sbe.*;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

public class RaftNode {

    public record AppendResult(boolean success, long matchIndex) {}
    public record CommittedEntry(long index, long term, byte[] payload) {}

    private final int nodeId;
    private final List<AegisClient> peers;

    private final AtomicReference<NodeState> state;
    private final AtomicLong currentTerm;
    private final AtomicInteger votedFor;
    private volatile long lastHeartbeatTime;
    private final AtomicBoolean running;
    private final RaftLog log;

    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;
    private long[] nextIndex;
    private long[] matchIndex;

    private final ConcurrentHashMap<Long, CompletableFuture<Long>> pendingCommits = new ConcurrentHashMap<>();
    private final List<Consumer<CommittedEntry>> commitListeners = new CopyOnWriteArrayList<>();

    public RaftNode(int id, List<AegisClient> peerClients, Path logDir) throws IOException {
        nodeId = id;
        peers = peerClients;

        Path nodeLogDir = logDir.resolve("raft-" + id);
        log = new RaftLog(nodeLogDir);

        state = new AtomicReference<>(NodeState.FOLLOWER);
        currentTerm = new AtomicLong(log.getLastTerm());
        votedFor = new AtomicInteger(-1);
        lastHeartbeatTime = System.currentTimeMillis();
        running = new AtomicBoolean(false);

        nextIndex = new long[peerClients.size() + 1];
        matchIndex = new long[peerClients.size() + 1];
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            Thread.ofVirtual().name("raft-election-" + nodeId).start(this::electionLoop);
            Thread.ofVirtual().name("raft-heartbeat-" + nodeId).start(this::heartbeatLoop);
        }
    }

    public void stop() {
        running.set(false);
        try {
            log.close();
        } catch (Exception e) {
            // Ignore on shutdown
        }
    }

    public long appendLog(byte[] payload) {
        return appendLogAndAwaitCommit(payload, Duration.ofSeconds(5));
    }

    public long appendLogAndAwaitCommit(byte[] payload, Duration timeout) {
        long index;
        CompletableFuture<Long> future = new CompletableFuture<>();
        synchronized (this) {
            if (state.get() != NodeState.LEADER) {
                throw new IllegalStateException("Not the leader");
            }
            index = log.append(currentTerm.get(), payload);
            pendingCommits.put(index, future);

            if (peers.isEmpty()) {
                commitIndex = index;
                applyCommittedEntries();
            }
        }

        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            pendingCommits.remove(index);
            throw new CompletionException("Consensus commit timed out for log index " + index, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pendingCommits.remove(index);
            throw new CompletionException("Consensus interrupted for log index " + index, e);
        } catch (ExecutionException e) {
            throw new CompletionException(e.getCause());
        }
    }

    public synchronized boolean handleRequestVote(long candidateTerm, int candidateId, long candidateLastIndex, long candidateLastTerm) {
        if (candidateTerm > currentTerm.get()) {
            stepDown(candidateTerm);
        }
        if (candidateTerm < currentTerm.get()) {
            return false;
        }

        int currentVotedFor = votedFor.get();
        boolean canVote = (currentVotedFor == -1 || currentVotedFor == candidateId);

        long myLastTerm = log.getLastTerm();
        long myLastIndex = log.getLastIndex();
        boolean isUpToDate = (candidateLastTerm > myLastTerm)
                || (candidateLastTerm == myLastTerm && candidateLastIndex >= myLastIndex);

        if (canVote && isUpToDate) {
            voteFor(candidateId);
            resetHeartbeat();
            return true;
        }
        return false;
    }

    public synchronized AppendResult handleAppendEntries(
            long leaderTerm,
            int leaderId,
            long prevLogIndex,
            long prevLogTerm,
            long leaderCommit,
            AppendEntriesRequestDecoder.EntriesDecoder entriesDecoder) {

        if (leaderTerm > currentTerm.get()) {
            stepDown(leaderTerm);
        }
        if (leaderTerm < currentTerm.get()) {
            return new AppendResult(false, log.getLastIndex());
        }

        resetHeartbeat();

        if (prevLogIndex > 0) {
            if (log.getLastIndex() < prevLogIndex) {
                return new AppendResult(false, log.getLastIndex());
            }
            if (log.getTerm(prevLogIndex) != prevLogTerm) {
                return new AppendResult(false, Math.min(log.getLastIndex(), prevLogIndex - 1));
            }
        }

        while (entriesDecoder.hasNext()) {
            entriesDecoder.next();
            long entryTerm = entriesDecoder.entryTerm();
            long entryIndex = entriesDecoder.entryIndex();
            int payloadLength = entriesDecoder.payloadLength();
            byte[] rawEntry = new byte[payloadLength];
            entriesDecoder.getPayload(rawEntry, 0, payloadLength);

            if (entryIndex <= log.getLastIndex()) {
                if (log.getTerm(entryIndex) != entryTerm) {
                    log.truncate(entryIndex);
                    log.appendRaw(entryTerm, entryIndex, rawEntry);
                }
            } else {
                log.appendRaw(entryTerm, entryIndex, rawEntry);
            }
        }

        if (leaderCommit > commitIndex) {
            commitIndex = Math.min(leaderCommit, log.getLastIndex());
            applyCommittedEntries();
        }

        return new AppendResult(true, log.getLastIndex());
    }

    private void electionLoop() {
        while (running.get()) {
            long timeout = ThreadLocalRandom.current().nextLong(150, 301);
            try {
                Thread.sleep(timeout);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }

            if (System.currentTimeMillis() - lastHeartbeatTime >= timeout) {
                if (state.get() != NodeState.LEADER) {
                    startElection();
                }
            }
        }
    }

    private void heartbeatLoop() {
        MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
        AppendEntriesRequestEncoder requestEncoder = new AppendEntriesRequestEncoder();
        MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
        AppendEntriesResponseDecoder responseDecoder = new AppendEntriesResponseDecoder();

        while (running.get()) {
            try {
                Thread.sleep(40);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }

            if (state.get() == NodeState.LEADER) {
                long term = currentTerm.get();
                long lastLogIndex = log.getLastIndex();

                for (int i = 0; i < peers.size(); i++) {
                    AegisClient peer = peers.get(i);
                    if (!running.get() || state.get() != NodeState.LEADER) break;

                    long nextIdx = nextIndex[i];
                    long prevLogIndex = nextIdx - 1;
                    long prevLogTerm = log.getTerm(prevLogIndex);

                    ByteBuffer outBuffer = ByteBuffer.allocateDirect(4096);
                    UnsafeBuffer outUnsafeBuffer = new UnsafeBuffer(outBuffer);

                    requestEncoder.wrapAndApplyHeader(outUnsafeBuffer, 0, headerEncoder)
                            .term(term)
                            .leaderId(nodeId)
                            .prevLogIndex(prevLogIndex)
                            .prevLogTerm(prevLogTerm)
                            .leaderCommit(commitIndex);

                    boolean hasEntry = (lastLogIndex >= nextIdx);
                    AppendEntriesRequestEncoder.EntriesEncoder entriesEncoder = requestEncoder.entriesCount(hasEntry ? 1 : 0);

                    if (hasEntry) {
                        byte[] rawEntry = log.readRaw(nextIdx);
                        entriesEncoder.next()
                                .entryTerm(log.getTerm(nextIdx))
                                .entryIndex(nextIdx)
                                .entryType((short) 1)
                                .putPayload(rawEntry, 0, rawEntry.length);
                    }

                    byte[] outBytes = new byte[headerEncoder.encodedLength() + requestEncoder.encodedLength()];
                    outUnsafeBuffer.getBytes(0, outBytes);
                    SbeMessage request = SbeMessage.newBuilder().setPayload(ByteString.copyFrom(outBytes)).build();

                    try {
                        SbeMessage responseMsg = peer.getRaftStub().appendEntries(request);
                        UnsafeBuffer inBuffer = new UnsafeBuffer(responseMsg.getPayload().toByteArray());
                        headerDecoder.wrap(inBuffer, 0);
                        responseDecoder.wrap(inBuffer, headerDecoder.encodedLength(), headerDecoder.blockLength(), headerDecoder.version());

                        long respTerm = responseDecoder.term();
                        boolean success = responseDecoder.success() == 1;
                        long followerMatchIndex = responseDecoder.matchIndex();

                        synchronized (this) {
                            if (respTerm > currentTerm.get()) {
                                stepDown(respTerm);
                                break;
                            }
                            if (state.get() == NodeState.LEADER) {
                                if (success) {
                                    matchIndex[i] = followerMatchIndex;
                                    nextIndex[i] = matchIndex[i] + 1;
                                } else {
                                    nextIndex[i] = Math.max(1, Math.min(nextIndex[i] - 1, followerMatchIndex + 1));
                                }
                            }
                        }
                    } catch (Exception e) {
                        // Peer unreachable
                    }
                }

                checkAndUpdateLeaderCommit(term);
            }
        }
    }

    private synchronized void checkAndUpdateLeaderCommit(long term) {
        if (state.get() != NodeState.LEADER) return;

        long lastLogIndex = log.getLastIndex();
        int majority = (peers.size() + 1) / 2 + 1;

        for (long n = lastLogIndex; n > commitIndex; n--) {
            if (log.getTerm(n) == term) {
                int count = 1;
                for (int i = 0; i < peers.size(); i++) {
                    if (matchIndex[i] >= n) {
                        count++;
                    }
                }
                if (count >= majority) {
                    commitIndex = n;
                    applyCommittedEntries();
                    break;
                }
            }
        }
    }

    private synchronized void applyCommittedEntries() {
        while (commitIndex > lastApplied) {
            lastApplied++;
            byte[] payload = log.readPayload(lastApplied);
            CommittedEntry entry = new CommittedEntry(lastApplied, log.getTerm(lastApplied), payload);
            for (Consumer<CommittedEntry> listener : commitListeners) {
                try {
                    listener.accept(entry);
                } catch (Exception e) {
                    // Ignore listener errors
                }
            }
            CompletableFuture<Long> future = pendingCommits.remove(lastApplied);
            if (future != null) {
                future.complete(lastApplied);
            }
        }
    }

    private void startElection() {
        long newTerm;
        long lastLogIndex;
        long lastLogTerm;
        synchronized (this) {
            transitionTo(NodeState.CANDIDATE);
            newTerm = currentTerm.incrementAndGet();
            voteFor(nodeId);
            lastHeartbeatTime = System.currentTimeMillis();
            lastLogIndex = log.getLastIndex();
            lastLogTerm = log.getLastTerm();
        }

        int votes = 1;
        int majority = (peers.size() + 1) / 2 + 1;

        MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
        RequestVoteRequestEncoder requestEncoder = new RequestVoteRequestEncoder();
        ByteBuffer outBuffer = ByteBuffer.allocateDirect(128);
        UnsafeBuffer outUnsafeBuffer = new UnsafeBuffer(outBuffer);

        requestEncoder.wrapAndApplyHeader(outUnsafeBuffer, 0, headerEncoder)
                .term(newTerm)
                .candidateId(nodeId)
                .lastLogIndex(lastLogIndex)
                .lastLogTerm(lastLogTerm);

        byte[] outBytes = new byte[headerEncoder.encodedLength() + requestEncoder.encodedLength()];
        outUnsafeBuffer.getBytes(0, outBytes);
        SbeMessage request = SbeMessage.newBuilder().setPayload(ByteString.copyFrom(outBytes)).build();

        MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
        RequestVoteResponseDecoder responseDecoder = new RequestVoteResponseDecoder();

        for (AegisClient peer : peers) {
            if (!running.get() || state.get() != NodeState.CANDIDATE) break;
            try {
                SbeMessage responseMsg = peer.getRaftStub().requestVote(request);

                UnsafeBuffer inBuffer = new UnsafeBuffer(responseMsg.getPayload().toByteArray());
                headerDecoder.wrap(inBuffer, 0);
                responseDecoder.wrap(inBuffer, headerDecoder.encodedLength(), headerDecoder.blockLength(), headerDecoder.version());

                long respTerm = responseDecoder.term();
                boolean granted = responseDecoder.voteGranted() == 1;

                synchronized (this) {
                    if (respTerm > currentTerm.get()) {
                        stepDown(respTerm);
                        return;
                    }
                    if (granted && state.get() == NodeState.CANDIDATE) {
                        votes++;
                        if (votes >= majority) {
                            transitionTo(NodeState.LEADER);
                            for (int i = 0; i < peers.size(); i++) {
                                nextIndex[i] = log.getLastIndex() + 1;
                                matchIndex[i] = 0;
                            }
                            return;
                        }
                    }
                }
            } catch (Exception e) {
                // Peer unreachable
            }
        }
    }

    public int getNodeId() { return nodeId; }
    public NodeState getState() { return state.get(); }
    public long getCurrentTerm() { return currentTerm.get(); }
    public int getVotedFor() { return votedFor.get(); }
    public long getCommitIndex() { return commitIndex; }
    public long getLastApplied() { return lastApplied; }
    public RaftLog getLog() { return log; }

    public void registerCommitListener(Consumer<CommittedEntry> listener) {
        commitListeners.add(listener);
    }

    public synchronized void transitionTo(NodeState newState) {
        state.set(newState);
    }

    public synchronized void stepDown(long newTerm) {
        currentTerm.set(newTerm);
        votedFor.set(-1);
        transitionTo(NodeState.FOLLOWER);
    }

    public synchronized void voteFor(int candidateId) {
        votedFor.set(candidateId);
    }

    public void resetHeartbeat() {
        lastHeartbeatTime = System.currentTimeMillis();
    }
}
