package org.aegis.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

class AppendOnlyLogTest {

    @Test
    void testBasicAppend(@TempDir Path tempDir) throws Exception {
        byte[] payload1 = new byte[10];
        Arrays.fill(payload1, (byte) 7);
        
        byte[] payload2 = new byte[20];
        Arrays.fill(payload2, (byte) 8);

        long offset1;
        long offset2;
        
        try (AppendOnlyLog log = new AppendOnlyLog(tempDir, 1024 * 1024)) {
            offset1 = log.append(payload1);
            offset2 = log.append(payload2);
        }

        assertThat(tempDir.resolve("00000000.log")).exists();
        assertThat(offset1).isZero();
        assertThat(offset2).isEqualTo(10 + Integer.BYTES);
    }

    @Test
    void testSegmentRotation(@TempDir Path tempDir) throws Exception {
        long segmentSize = 64; // Small size to force rotation
        
        byte[] payload1 = new byte[40]; // 44 bytes total
        Arrays.fill(payload1, (byte) 1);
        
        byte[] payload2 = new byte[40]; // 44 bytes total, won't fit in 64 - 44 = 20 remaining bytes. Will go to next segment.
        Arrays.fill(payload2, (byte) 2);

        long offset1;
        long offset2;

        try (AppendOnlyLog log = new AppendOnlyLog(tempDir, segmentSize)) {
            offset1 = log.append(payload1);
            offset2 = log.append(payload2);
        }

        assertThat(tempDir.resolve("00000000.log")).exists();
        assertThat(tempDir.resolve("00000001.log")).exists();
        assertThat(offset1).isZero();
        assertThat(offset2).isEqualTo(64); // Offset jumps to the start of next segment
    }
}
