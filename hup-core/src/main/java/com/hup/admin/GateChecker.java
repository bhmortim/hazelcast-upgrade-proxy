package com.hup.admin;

import com.hup.cluster.ClusterHealthMonitor;
import com.hup.dualwrite.RetryQueue;
import com.hup.migration.MigrationEngine;
import com.hup.routing.MigrationPhase;
import com.hup.validation.ValidationEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Checks whether phase transition safety gates are met before allowing
 * an operator to advance the migration phase.
 *
 * <p>Each target phase has specific preconditions that must be satisfied.
 * Gates return a map of named checks with pass/fail status and detail messages.</p>
 */
public class GateChecker {

    private static final Logger LOG = LoggerFactory.getLogger(GateChecker.class);

    /** Maximum acceptable retry queue depth for MIGRATION gate. */
    private static final int RETRY_QUEUE_STABLE_THRESHOLD = 100;

    private final ClusterHealthMonitor health;
    private final MigrationEngine migration;
    private final ValidationEngine validation;
    private final RetryQueue retryQueue;

    /**
     * Result of a single gate check.
     *
     * @param met    whether the gate condition is satisfied
     * @param detail human-readable description of the gate status
     */
    public record GateResult(boolean met, String detail) {}

    public GateChecker(ClusterHealthMonitor health,
                       MigrationEngine migration,
                       ValidationEngine validation,
                       RetryQueue retryQueue) {
        this.health = health;
        this.migration = migration;
        this.validation = validation;
        this.retryQueue = retryQueue;
    }

    /**
     * Check all gates for the given target phase.
     *
     * @param targetPhase the phase the operator wants to advance to
     * @return map of gate name to gate result
     */
    public Map<String, GateResult> checkGates(MigrationPhase targetPhase) {
        Map<String, GateResult> gates = new LinkedHashMap<>();

        switch (targetPhase) {
            case DUAL_WRITE -> {
                boolean modernHealthy = health.isModernHealthy();
                gates.put("modern_cluster_healthy", new GateResult(
                        modernHealthy,
                        modernHealthy ? "Modern cluster is healthy"
                                : "Modern cluster is not healthy or not connected"
                ));
            }

            case MIGRATION -> {
                boolean modernHealthy = health.isModernHealthy();
                gates.put("modern_cluster_healthy", new GateResult(
                        modernHealthy,
                        modernHealthy ? "Modern cluster is healthy"
                                : "Modern cluster is not healthy"
                ));

                long queueDepth = retryQueue.depth();
                boolean queueStable = queueDepth < RETRY_QUEUE_STABLE_THRESHOLD;
                gates.put("dual_write_stable", new GateResult(
                        queueStable,
                        String.format("Retry queue depth: %d (threshold: %d)",
                                queueDepth, RETRY_QUEUE_STABLE_THRESHOLD)
                ));
            }

            case READ_FLIP -> {
                boolean migrationComplete = migration.isComplete();
                gates.put("migration_complete", new GateResult(
                        migrationComplete,
                        migrationComplete ? "All map migrations complete"
                                : "Migration is still in progress"
                ));

                boolean validationPassed = validation.isAllPassing();
                gates.put("validation_passed", new GateResult(
                        validationPassed,
                        validationPassed ? "All validations passing"
                                : "Validation has not passed or has not been run"
                ));

                long queueDepth = retryQueue.depth();
                boolean queueEmpty = queueDepth == 0;
                gates.put("retry_queue_empty", new GateResult(
                        queueEmpty,
                        String.format("Retry queue depth: %d", queueDepth)
                ));
            }

            case CUTOVER -> {
                boolean modernHealthy = health.isModernHealthy();
                gates.put("modern_cluster_healthy", new GateResult(
                        modernHealthy,
                        modernHealthy ? "Modern cluster is healthy"
                                : "Modern cluster is not healthy"
                ));

                long queueDepth = retryQueue.depth();
                boolean queueEmpty = queueDepth == 0;
                gates.put("retry_queue_empty", new GateResult(
                        queueEmpty,
                        String.format("Retry queue depth: %d", queueDepth)
                ));
            }

            case PASSTHROUGH -> {
                // Rolling back to PASSTHROUGH has no gates
                gates.put("always_allowed", new GateResult(true, "Rollback to PASSTHROUGH is always allowed"));
            }
        }

        LOG.info("Gate check for {}: {}", targetPhase,
                gates.entrySet().stream()
                        .map(e -> e.getKey() + "=" + (e.getValue().met() ? "PASS" : "FAIL"))
                        .reduce((a, b) -> a + ", " + b)
                        .orElse("none"));

        return gates;
    }

    /**
     * Check whether all gates are met for the given target phase.
     *
     * @param targetPhase the phase to check
     * @return true if all gates are met
     */
    public boolean allGatesMet(MigrationPhase targetPhase) {
        return checkGates(targetPhase).values().stream().allMatch(GateResult::met);
    }
}
