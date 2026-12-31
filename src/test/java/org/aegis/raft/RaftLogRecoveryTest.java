package org.aegis.raft;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class RaftLogRecoveryTest {

    @Test
    void testCrashRecoveryRebuildsIndex(@TempDir Path tempDir) throws Exception {
        try (RaftLog log = new RaftLog(tempDir)) {
            for (int i = 1; i <= 5; i++) {
                byte[] payload = ("payload-" + i).getBytes(StandardCharsets.UTF_8);
                long index = log.append(1, payload);
                assertThat(index).isEqualTo(i);
            }
            assertThat(log.getLastIndex()).isEqualTo(5);
            assertThat(log.getLastTerm()).isEqualTo(1);
        }

        // Simulate restart after crash
        try (RaftLog recoveredLog = new RaftLog(tempDir)) {
            assertThat(recoveredLog.getLastIndex()).isEqualTo(5);
            assertThat(recoveredLog.getLastTerm()).isEqualTo(1);

            for (int i = 1; i <= 5; i++) {
                byte[] payload = recoveredLog.readPayload(i);
                assertThat(new String(payload, StandardCharsets.UTF_8)).isEqualTo("payload-" + i);
            }

            // Append on recovered log continues correctly
            long newIndex = recoveredLog.append(2, "payload-6".getBytes(StandardCharsets.UTF_8));
            assertThat(newIndex).isEqualTo(6);
            assertThat(recoveredLog.getLastTerm()).isEqualTo(2);
            assertThat(new String(recoveredLog.readPayload(6), StandardCharsets.UTF_8)).isEqualTo("payload-6");
        }
    }
}
