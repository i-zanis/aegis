package org.aegis.raft;

import org.aegis.core.AppendOnlyLog;
import org.aegis.core.WalReader;
import org.aegis.sbe.LogEntryDecoder;
import org.aegis.sbe.LogEntryEncoder;
import org.aegis.sbe.MessageHeaderDecoder;
import org.aegis.sbe.MessageHeaderEncoder;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Raft Log abstraction backed by zero-copy MemorySegment Write-Ahead Log.
 */
public class RaftLog implements AutoCloseable {

    public record LogEntryMeta(long term, long offset) {}

    private final AppendOnlyLog wal;
    private final List<LogEntryMeta> entries = new ArrayList<>();
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final LogEntryEncoder entryEncoder = new LogEntryEncoder();

    public RaftLog(Path logDir) throws IOException {
        if (!Files.exists(logDir)) {
            Files.createDirectories(logDir);
        }
        
        entries.add(new LogEntryMeta(0, 0)); // Index 0 dummy

        Path initialSegment = logDir.resolve("00000000.log");
        if (Files.exists(initialSegment)) {
            try (WalReader reader = new WalReader(logDir, 1024 * 1024 * 1024)) {
                MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
                LogEntryDecoder entryDecoder = new LogEntryDecoder();
                while (reader.readNext(entryDecoder, headerDecoder)) {
                    long term = entryDecoder.term();
                    long offset = reader.getLastReadOffset();
                    entries.add(new LogEntryMeta(term, offset));
                }
                wal = new AppendOnlyLog(logDir);
                wal.setWriteOffset(reader.getNextAppendOffset());
            } catch (Exception e) {
                throw new IOException("Failed to recover WAL", e);
            }
        } else {
            wal = new AppendOnlyLog(logDir);
        }
    }

    public synchronized long append(long term, byte[] payload) {
        long index = entries.size();

        ByteBuffer buffer = ByteBuffer.allocateDirect(1024 + payload.length);
        UnsafeBuffer unsafeBuffer = new UnsafeBuffer(buffer);

        entryEncoder.wrapAndApplyHeader(unsafeBuffer, 0, headerEncoder)
                .term(term)
                .index(index)
                .type((short) 1);
        entryEncoder.putPayload(payload, 0, payload.length);

        byte[] outBytes = new byte[headerEncoder.encodedLength() + entryEncoder.encodedLength()];
        unsafeBuffer.getBytes(0, outBytes);

        long offset = wal.append(outBytes);
        entries.add(new LogEntryMeta(term, offset));
        return index;
    }

    public synchronized long appendRaw(long term, long index, byte[] rawLogEntryBytes) {
        long offset = wal.append(rawLogEntryBytes);
        while (entries.size() <= index) {
            entries.add(new LogEntryMeta(term, offset));
        }
        entries.set((int) index, new LogEntryMeta(term, offset));
        return offset;
    }

    public synchronized void truncate(long fromIndex) {
        while (entries.size() > fromIndex) {
            entries.removeLast();
        }
    }

    public synchronized long getLastIndex() {
        return entries.size() - 1;
    }

    public synchronized long getLastTerm() {
        return entries.isEmpty() ? 0 : entries.getLast().term();
    }

    public synchronized long getTerm(long index) {
        if (index <= 0 || index >= entries.size()) {
            return 0;
        }
        return entries.get((int) index).term();
    }

    public synchronized long getOffset(long index) {
        if (index <= 0 || index >= entries.size()) {
            return 0;
        }
        return entries.get((int) index).offset();
    }

    public synchronized byte[] readRaw(long index) {
        if (index <= 0 || index >= entries.size()) {
            return new byte[0];
        }
        return wal.readAt(entries.get((int) index).offset());
    }

    public synchronized byte[] readPayload(long index) {
        byte[] raw = readRaw(index);
        if (raw.length == 0) {
            return new byte[0];
        }
        UnsafeBuffer buffer = new UnsafeBuffer(raw);
        MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
        LogEntryDecoder entryDecoder = new LogEntryDecoder();
        headerDecoder.wrap(buffer, 0);
        entryDecoder.wrap(buffer, headerDecoder.encodedLength(), headerDecoder.blockLength(), headerDecoder.version());
        byte[] payload = new byte[entryDecoder.payloadLength()];
        entryDecoder.getPayload(payload, 0, payload.length);
        return payload;
    }

    @Override
    public synchronized void close() throws Exception {
        wal.close();
    }
}
