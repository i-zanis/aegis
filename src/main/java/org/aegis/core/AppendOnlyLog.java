package org.aegis.core;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static java.lang.foreign.ValueLayout.JAVA_INT;

/**
 * Zero-copy Write-Ahead Log with segment rotation.
 * Bypasses JVM heap to achieve extremely high throughput.
 */
public class AppendOnlyLog implements AutoCloseable {

    private static final long DEFAULT_SEGMENT_SIZE = 1024 * 1024 * 1024; // 1GB
    private final long segmentSize;
    private final Path logDir;
    private final AtomicLong writeOffset;

    private final ConcurrentHashMap<Integer, MappedSegment> segments = new ConcurrentHashMap<>();

    private record MappedSegment(Arena arena, FileChannel channel, MemorySegment memorySegment) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            arena.close();
            channel.close();
        }
    }

    public AppendOnlyLog(Path logDir) throws IOException {
        this(logDir, DEFAULT_SEGMENT_SIZE);
    }

    public AppendOnlyLog(Path logDir, long segmentSize) throws IOException {
        this.logDir = logDir;
        this.segmentSize = segmentSize;
        this.writeOffset = new AtomicLong(0);
        getOrMapSegment(0);
    }

    public long getWriteOffset() {
        return writeOffset.get();
    }

    public void setWriteOffset(long offset) {
        this.writeOffset.set(offset);
        getOrMapSegment((int) (offset / segmentSize));
    }

    private MappedSegment getOrMapSegment(int index) {
        return segments.computeIfAbsent(index, i -> {
            try {
                Path segmentPath = logDir.resolve(String.format("%08d.log", i));
                FileChannel channel = FileChannel.open(segmentPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
                Arena arena = Arena.ofShared();
                MemorySegment mapped = channel.map(FileChannel.MapMode.READ_WRITE, 0, segmentSize, arena);
                return new MappedSegment(arena, channel, mapped);
            } catch (IOException e) {
                throw new RuntimeException("Failed to map segment " + i, e);
            }
        });
    }

    /**
     * Appends a byte array payload directly to off-heap memory.
     * Rotates segments atomically when capacity is reached.
     *
     * @param payload The binary data.
     * @return The absolute offset of the written record.
     */
    public long append(byte[] payload) {
        int recordLength = payload.length;
        int totalSize = recordLength + Integer.BYTES;

        long currentOffset;
        long offsetToReturn;
        while (true) {
            currentOffset = writeOffset.get();
            long posInSegment = currentOffset % segmentSize;

            if (posInSegment + totalSize > segmentSize) {
                long nextSegmentStart = ((currentOffset / segmentSize) + 1) * segmentSize;
                writeOffset.compareAndSet(currentOffset, nextSegmentStart);
                continue;
            }

            if (writeOffset.compareAndSet(currentOffset, currentOffset + totalSize)) {
                offsetToReturn = currentOffset;
                break;
            }
        }

        int segmentIndex = (int) (offsetToReturn / segmentSize);
        long pos = offsetToReturn % segmentSize;

        MemorySegment segment = getOrMapSegment(segmentIndex).memorySegment();

        // Write length header allowing unaligned memory access
        segment.set(JAVA_INT.withByteAlignment(1), pos, recordLength);

        // Write payload
        MemorySegment payloadSegment = MemorySegment.ofArray(payload);
        MemorySegment.copy(payloadSegment, 0, segment, pos + Integer.BYTES, recordLength);

        return offsetToReturn;
    }

    /**
     * Reads a payload at a specific absolute offset.
     *
     * @param offset The absolute offset returned by append().
     * @return The binary payload.
     */
    public byte[] readAt(long offset) {
        int segmentIndex = (int) (offset / segmentSize);
        long pos = offset % segmentSize;

        MemorySegment segment = getOrMapSegment(segmentIndex).memorySegment();
        int recordLength = segment.get(JAVA_INT.withByteAlignment(1), pos);

        byte[] payload = new byte[recordLength];
        MemorySegment payloadSegment = MemorySegment.ofArray(payload);
        MemorySegment.copy(segment, pos + Integer.BYTES, payloadSegment, 0, recordLength);
        return payload;
    }

    @Override
    public void close() throws Exception {
        for (MappedSegment ms : segments.values()) {
            ms.close();
        }
        segments.clear();
    }
}