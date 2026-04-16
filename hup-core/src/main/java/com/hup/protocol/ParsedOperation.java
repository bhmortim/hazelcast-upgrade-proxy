package com.hup.protocol;

import io.netty.buffer.ByteBuf;

/**
 * A decoded Protocol 1.0 request, ready for routing.
 *
 * Contains the semantically extracted fields common across operations,
 * plus the raw payload for operations the proxy doesn't deeply inspect.
 */
public record ParsedOperation(
        /** Original Protocol 1.0 message type (e.g. 0x0101 for Map.put). */
        int messageType,

        /** Correlation ID for request/response matching. */
        int correlationId,

        /** Target partition (-1 for non-partitioned). */
        int partitionId,

        /** Classified operation type for routing decisions. */
        OperationType operationType,

        /** Map/collection name (null for non-data-structure ops). */
        String name,

        /** Serialized key Data blob (null if N/A). */
        byte[] keyData,

        /** Serialized value Data blob (null if N/A). */
        byte[] valueData,

        /** Second value for compare-and-swap operations (old value for replaceIfSame, etc). */
        byte[] extraData,

        /** Thread ID from the client (used for lock ownership). */
        long threadId,

        /** TTL in milliseconds (0 = infinite). */
        long ttl,

        /** Full raw payload for pass-through or unsupported operations. */
        ByteBuf rawPayload
) {
    /** Convenience: is this a map operation? */
    public boolean isMapOperation() {
        return OperationClassifier.isMapOperation(messageType);
    }

    /** Convenience: is this a lifecycle/infra operation handled by the proxy? */
    public boolean isLifecycle() {
        return operationType == OperationType.LIFECYCLE;
    }
}
