package com.hup.routing;

import com.hup.protocol.OperationType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Determines where to route each operation based on the current migration phase
 * and the operation type.
 *
 * <p>Phase transitions are operator-controlled (via the Admin API).
 * The routing engine never advances phases on its own.</p>
 *
 * <h3>Routing matrix</h3>
 * <pre>
 *   PASSTHROUGH  : everything   -> LEGACY_ONLY / LEGACY   (LIFECYCLE -> PROXY_HANDLED / PROXY)
 *   DUAL_WRITE   : READ         -> LEGACY_ONLY / LEGACY
 *   MIGRATION    : WRITE+RW+IW  -> BOTH / LEGACY
 *                : LISTENER     -> LEGACY_ONLY / LEGACY
 *                : LIFECYCLE    -> PROXY_HANDLED / PROXY
 *   READ_FLIP    : READ         -> MODERN_ONLY / MODERN
 *                : WRITE+RW+IW  -> BOTH / MODERN
 *                : LISTENER     -> MODERN_ONLY / MODERN
 *                : LIFECYCLE    -> PROXY_HANDLED / PROXY
 *   CUTOVER      : everything   -> MODERN_ONLY / MODERN   (LIFECYCLE -> PROXY_HANDLED / PROXY)
 * </pre>
 */
public class RoutingEngine {

    private static final Logger LOG = LoggerFactory.getLogger(RoutingEngine.class);

    private volatile MigrationPhase currentPhase = MigrationPhase.PASSTHROUGH;

    // ── Pre-built immutable decisions (avoid allocation on the hot path) ──

    private static final RoutingDecision LEGACY = new RoutingDecision(
            RoutingDecision.Target.LEGACY_ONLY, RoutingDecision.AuthoritativeSource.LEGACY);

    private static final RoutingDecision MODERN = new RoutingDecision(
            RoutingDecision.Target.MODERN_ONLY, RoutingDecision.AuthoritativeSource.MODERN);

    private static final RoutingDecision BOTH_AUTH_LEGACY = new RoutingDecision(
            RoutingDecision.Target.BOTH, RoutingDecision.AuthoritativeSource.LEGACY);

    private static final RoutingDecision BOTH_AUTH_MODERN = new RoutingDecision(
            RoutingDecision.Target.BOTH, RoutingDecision.AuthoritativeSource.MODERN);

    private static final RoutingDecision PROXY = new RoutingDecision(
            RoutingDecision.Target.PROXY_HANDLED, RoutingDecision.AuthoritativeSource.PROXY);

    // ── Routing ──────────────────────────────────────────────────────

    /**
     * Determine the routing decision for the given operation type under the current phase.
     *
     * @param opType the classified operation type
     * @return routing decision indicating target cluster(s) and authoritative source
     */
    public RoutingDecision route(OperationType opType) {
        if (opType == OperationType.LIFECYCLE) {
            return PROXY;
        }

        return switch (currentPhase) {
            case PASSTHROUGH -> LEGACY;

            case DUAL_WRITE, MIGRATION -> switch (opType) {
                case READ -> LEGACY;
                case WRITE, READ_WRITE, IDEMPOTENT_WRITE -> BOTH_AUTH_LEGACY;
                case LISTENER -> LEGACY;
                case LIFECYCLE -> PROXY; // unreachable — guarded above
            };

            case READ_FLIP -> switch (opType) {
                case READ -> MODERN;
                case WRITE, READ_WRITE, IDEMPOTENT_WRITE -> BOTH_AUTH_MODERN;
                case LISTENER -> MODERN;
                case LIFECYCLE -> PROXY; // unreachable — guarded above
            };

            case CUTOVER -> MODERN;
        };
    }

    // ── Phase management ─────────────────────────────────────────────

    /**
     * Return the current migration phase.
     */
    public MigrationPhase getCurrentPhase() {
        return currentPhase;
    }

    /**
     * Advance to the next migration phase.
     *
     * @throws IllegalStateException if already at the final phase (CUTOVER)
     */
    public void advancePhase() {
        MigrationPhase previous = this.currentPhase;
        this.currentPhase = previous.next();
        LOG.info("Phase advanced: {} -> {}", previous, this.currentPhase);
    }

    /**
     * Rollback to the previous migration phase.
     *
     * @throws IllegalStateException if already at the initial phase (PASSTHROUGH)
     */
    public void rollbackPhase() {
        MigrationPhase previous = this.currentPhase;
        this.currentPhase = previous.previous();
        LOG.info("Phase rolled back: {} -> {}", previous, this.currentPhase);
    }

    /**
     * Forcibly set the migration phase. Use with care — intended for disaster recovery
     * and testing scenarios.
     *
     * @param phase the phase to jump to
     */
    public void setPhase(MigrationPhase phase) {
        MigrationPhase previous = this.currentPhase;
        this.currentPhase = phase;
        LOG.warn("Phase forcibly set: {} -> {}", previous, phase);
    }
}
