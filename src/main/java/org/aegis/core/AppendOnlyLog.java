package org.aegis.core;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicLong;

import static java.lang.foreign.ValueLayout.JAVA_INT;

/**
 * Zero-copy Write-Ahead Log
 * Bypasses JVM heap to achieve extremely high throughput.
 */
public class AppendOnlyLog implements AutoCloseable {

    private static final long SEGMENT_SIZE = 1024 * 1024 * 1024; // 1GB Segment
    private final FileChannel channel;
    private final Arena arena;
    private final MemorySegment mappedSegment;
    private final AtomicLong writeOffset;

    public AppendOnlyLog(Path logPath) throws IOException {
        this.channel = FileChannel.open(logPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        this.arena = Arena.ofShared();
        this.mappedSegment = channel.map(FileChannel.MapMode.READ_WRITE, 0, SEGMENT_SIZE, arena);
        this.writeOffset = new AtomicLong(0);
    }

    /**
     * Appends a byte array payload directly to off-heap memory.
     *
     * @param payload The binary data (e.g., serialized DAG task or Fencing Token).
     * @return The absolute offset of the written record.
     */
    public long append(byte[] payload) {
        int recordLength = payload.length;
        long offset = writeOffset.getAndAdd(recordLength + Integer.BYTES);

        // Write length header allowing unaligned memory access
        mappedSegment.set(JAVA_INT.withByteAlignment(1), offset, recordLength);

        // Write payload
        MemorySegment payloadSegment = MemorySegment.ofArray(payload);
        MemorySegment.copy(payloadSegment, 0, mappedSegment, offset + Integer.BYTES, recordLength);

        return offset;
    }

    /**
     * Reads a payload at a specific offset.
     *
     * @param offset The absolute offset returned by append().
     * @return The binary payload.
     */
    public byte[] readAt(long offset) {
        int recordLength = mappedSegment.get(JAVA_INT.withByteAlignment(1), offset);
        byte[] payload = new byte[recordLength];
        MemorySegment payloadSegment = MemorySegment.ofArray(payload);
        MemorySegment.copy(mappedSegment, offset + Integer.BYTES, payloadSegment, 0, recordLength);
        return payload;
    }

    @Override
    public void close() throws Exception {
        arena.close();
        channel.close();
    }
}