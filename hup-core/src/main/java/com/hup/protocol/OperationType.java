package com.hup.protocol;

/**
 * Classification of a Hazelcast client protocol operation for routing purposes.
 */
public enum OperationType {
    /** Read-only: get, containsKey, size, keySet, etc. */
    READ,
    /** Mutating: put, remove, set, clear, delete, etc. */
    WRITE,
    /** Both reads and mutates: getAndPut, getAndRemove, replace-return-old, etc. */
    READ_WRITE,
    /** Event listener registration: addEntryListener, addMessageListener, etc. */
    LISTENER,
    /** Connection lifecycle: auth, ping, getPartitions, membershipListener */
    LIFECYCLE,
    /** Idempotent write safe to replay: putIfAbsent */
    IDEMPOTENT_WRITE
}
