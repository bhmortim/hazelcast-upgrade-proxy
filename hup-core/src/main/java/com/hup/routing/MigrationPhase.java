package com.hup.routing;

/**
 * The five phases of a zero-downtime Hazelcast migration.
 *
 * Phase transitions are operator-controlled via the Admin API —
 * they never advance automatically.
 */
public enum MigrationPhase {

    /** All traffic to 3.11. Proxy is a transparent pass-through. */
    PASSTHROUGH,

    /** Writes go to both 3.11 (primary) and 5.x. Reads from 3.11. */
    DUAL_WRITE,

    /** Dual-write continues. Migration engine bulk-copies historical data 3.11→5.x. */
    MIGRATION,

    /** Reads from 5.x. Writes still to both (5.x now primary). Shadow validation active. */
    READ_FLIP,

    /** 5.x only. 3.11 disconnected, ready for decommission. */
    CUTOVER;

    public MigrationPhase next() {
        return switch (this) {
            case PASSTHROUGH -> DUAL_WRITE;
            case DUAL_WRITE  -> MIGRATION;
            case MIGRATION   -> READ_FLIP;
            case READ_FLIP   -> CUTOVER;
            case CUTOVER     -> throw new IllegalStateException("Already at final phase");
        };
    }

    public MigrationPhase previous() {
        return switch (this) {
            case PASSTHROUGH -> throw new IllegalStateException("Already at initial phase");
            case DUAL_WRITE  -> PASSTHROUGH;
            case MIGRATION   -> DUAL_WRITE;
            case READ_FLIP   -> MIGRATION;
            case CUTOVER     -> READ_FLIP;
        };
    }

    public boolean canAdvance() {
        return this != CUTOVER;
    }

    public boolean canRollback() {
        return this != PASSTHROUGH;
    }
}
