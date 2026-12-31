package org.aegis.execution;

import org.aegis.sbe.DagPayloadDecoder;
import org.aegis.sbe.DagPayloadEncoder;
import org.aegis.sbe.MessageHeaderDecoder;
import org.aegis.sbe.MessageHeaderEncoder;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public class DagPayloadCodec {

    public static byte[] encode(long idempotencyKey, long taskId, List<Long> dependencies, byte[] taskData) {
        MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
        DagPayloadEncoder encoder = new DagPayloadEncoder();

        int estimatedSize = 128 + (dependencies.size() * 8) + taskData.length;
        ByteBuffer byteBuffer = ByteBuffer.allocateDirect(estimatedSize);
        UnsafeBuffer buffer = new UnsafeBuffer(byteBuffer);

        encoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .idempotencyKey(idempotencyKey)
                .taskId(taskId);

        DagPayloadEncoder.DependenciesEncoder depEncoder = encoder.dependenciesCount(dependencies.size());
        for (Long dep : dependencies) {
            depEncoder.next().depTaskId(dep);
        }

        encoder.putTaskData(taskData, 0, taskData.length);

        int totalLength = headerEncoder.encodedLength() + encoder.encodedLength();
        byte[] result = new byte[totalLength];
        buffer.getBytes(0, result);
        return result;
    }

    public static DagTask decode(byte[] sbeBytes) {
        UnsafeBuffer buffer = new UnsafeBuffer(sbeBytes);
        MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
        DagPayloadDecoder decoder = new DagPayloadDecoder();

        headerDecoder.wrap(buffer, 0);
        decoder.wrap(buffer, headerDecoder.encodedLength(), headerDecoder.blockLength(), headerDecoder.version());

        long idempotencyKey = decoder.idempotencyKey();
        long taskId = decoder.taskId();

        DagPayloadDecoder.DependenciesDecoder depDecoder = decoder.dependencies();
        List<Long> dependencies = new ArrayList<>();
        while (depDecoder.hasNext()) {
            depDecoder.next();
            dependencies.add(depDecoder.depTaskId());
        }

        int dataLength = decoder.taskDataLength();
        byte[] taskData = new byte[dataLength];
        decoder.getTaskData(taskData, 0, dataLength);

        return new DagTask(idempotencyKey, taskId, dependencies, taskData);
    }
}
