package com.hup.dualwrite;

/**
 * A failed secondary write that needs to be retried.
 * <p>
 * Immutable except for {@code attemptCount}, which is incremented on each
 * retry via {@link #withIncrementedAttempt()}.
 *
 * @param mapName      the target map name
 * @param keyData      serialized key Data blob (may be null for clear operations)
 * @param valueData    serialized value Data blob (may be null for removes/deletes)
 * @param ttlMs        TTL in milliseconds (0 = infinite)
 * @param messageType  original Protocol 1.0 message type (e.g. MAP_PUT, MAP_SET)
 * @param timestamp    epoch millis when this entry was first enqueued
 * @param attemptCount number of retry attempts so far
 */
public record RetryEntry(
        String mapName,
        byte[] keyData,
        byte[] valueData,
        long ttlMs,
        int messageType,
        long timestamp,
        int attemptCount
) {

    /**
     * Create a new RetryEntry with the attempt count incremented by one.
     */
    public RetryEntry withIncrementedAttempt() {
        return new RetryEntry(mapName, keyData, valueData, ttlMs, messageType, timestamp, attemptCount + 1);
    }

    /**
     * Returns the age of this entry in milliseconds (time since first enqueue).
     */
    public long ageMs() {
        return System.currentTimeMillis() - timestamp;
    }

    @Override
    public String toString() {
        return "RetryEntry{" +
                "map=" + mapName +
                ", msgType=0x" + Integer.toHexString(messageType) +
                ", attempts=" + attemptCount +
                ", ageMs=" + ageMs() +
                ", hasKey=" + (keyData != null) +
                ", hasValue=" + (valueData != null) +
                '}';
    }
}
