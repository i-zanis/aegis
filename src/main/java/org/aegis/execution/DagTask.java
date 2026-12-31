package org.aegis.execution;

import java.util.List;

public record DagTask(
        long idempotencyKey,
        long taskId,
        List<Long> dependencies,
        byte[] taskData
) {}
