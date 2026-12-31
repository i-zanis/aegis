package org.aegis.pipeline;

public class DagCommitEvent {

    private long logIndex;
    private long term;
    private byte[] payload;

    public void set(long logIndex, long term, byte[] payload) {
        this.logIndex = logIndex;
        this.term = term;
        this.payload = payload;
    }

    public long getLogIndex() {
        return logIndex;
    }

    public long getTerm() {
        return term;
    }

    public byte[] getPayload() {
        return payload;
    }

    public void clear() {
        this.payload = null;
    }
}
