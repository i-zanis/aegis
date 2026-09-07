package org.aegis.core;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.NoSuchElementException;

import static java.lang.foreign.ValueLayout.JAVA_INT;

/**
 * Crash recovery reader for the Zero-copy Write-Ahead Log.
 */
public class WalReader implements AutoCloseable {

    private final Path logDir;
    private final long segmentSize;
    
    private FileChannel currentChannel;
    private Arena currentArena;
    private MemorySegment mappedSegment;
    private int currentSegmentIndex;
    private long currentSegmentReadPosition;

    private byte[] nextRecord;

    public WalReader(Path dir, long size) throws IOException {
        logDir = dir;
        segmentSize = size;
        currentSegmentIndex = 0;
        currentSegmentReadPosition = 0;
        openSegment(0);
        advance();
    }

    private void openSegment(int index) throws IOException {
        closeCurrent();
        Path segmentPath = logDir.resolve(String.format("%08d.log", index));
        if (Files.exists(segmentPath)) {
            currentChannel = FileChannel.open(segmentPath, StandardOpenOption.READ);
            currentArena = Arena.ofShared();
            mappedSegment = currentChannel.map(FileChannel.MapMode.READ_ONLY, 0, currentChannel.size(), currentArena);
            currentSegmentIndex = index;
            currentSegmentReadPosition = 0;
        } else {
            mappedSegment = null;
        }
    }

    private void closeCurrent() throws IOException {
        if (currentArena != null) {
            currentArena.close();
            currentChannel.close();
            currentArena = null;
            currentChannel = null;
        }
    }

    private void advance() throws IOException {
        nextRecord = null;
        if (mappedSegment == null) {
            return;
        }

        while (true) {
            if (currentSegmentReadPosition + Integer.BYTES > mappedSegment.byteSize()) {
                // Not enough space for length header, roll to next segment
                openSegment(currentSegmentIndex + 1);
                if (mappedSegment == null) return;
                continue;
            }

            int recordLength = mappedSegment.get(JAVA_INT, currentSegmentReadPosition);
            
            if (recordLength == 0) {
                // Zero-filled padding, end of written records in this segment.
                // Try next segment.
                openSegment(currentSegmentIndex + 1);
                if (mappedSegment == null) return;
                continue;
            }

            if (currentSegmentReadPosition + Integer.BYTES + recordLength > mappedSegment.byteSize()) {
                // Incomplete record or corruption
                throw new IllegalStateException("Corrupt WAL segment: record length exceeds bounds");
            }

            // Valid record found
            nextRecord = new byte[recordLength];
            MemorySegment dest = MemorySegment.ofArray(nextRecord);
            MemorySegment.copy(mappedSegment, currentSegmentReadPosition + Integer.BYTES, dest, 0, recordLength);
            currentSegmentReadPosition += Integer.BYTES + recordLength;
            return;
        }
    }

    public boolean hasNext() {
        return nextRecord != null;
    }

    public byte[] next() throws IOException {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        byte[] record = nextRecord;
        advance();
        return record;
    }

    @Override
    public void close() throws Exception {
        closeCurrent();
    }
}
