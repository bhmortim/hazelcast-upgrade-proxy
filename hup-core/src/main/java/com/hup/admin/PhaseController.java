package com.hup.admin;

import com.hup.migration.MigrationEngine;
import com.hup.routing.MigrationPhase;
import com.hup.routing.RoutingEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Controls migration phase transitions with safety gate checks.
 *
 * <p>Before advancing to a new phase, all gates must be met (checked via
 * {@link GateChecker}). Side effects such as starting/stopping the migration
 * engine are triggered automatically on phase transitions.</p>
 */
public class PhaseController {

    private static final Logger LOG = LoggerFactory.getLogger(PhaseController.class);

    private final RoutingEngine router;
    private final GateChecker gateChecker;
    private final MigrationEngine migration;

    public PhaseController(RoutingEngine router,
                           GateChecker gateChecker,
                           MigrationEngine migration) {
        this.router = router;
        this.gateChecker = gateChecker;
        this.migration = migration;
    }

    /**
     * Advance to the next phase if all safety gates are met.
     *
     * @return the new phase after advancing
     * @throws IllegalStateException if gates are not met or already at the final phase
     */
    public MigrationPhase advancePhase() {
        MigrationPhase current = router.getCurrentPhase();

        if (!current.canAdvance()) {
            throw new IllegalStateException("Cannot advance from phase: " + current);
        }

        MigrationPhase target = current.next();

        if (!gateChecker.allGatesMet(target)) {
            var gates = gateChecker.checkGates(target);
            StringBuilder sb = new StringBuilder("Gates not met for " + target + ": ");
            gates.forEach((name, result) -> {
                if (!result.met()) {
                    sb.append(name).append(" (").append(result.detail()).append("), ");
                }
            });
            throw new IllegalStateException(sb.toString());
        }

        router.advancePhase();
        MigrationPhase newPhase = router.getCurrentPhase();

        // Side effects
        onPhaseAdvanced(current, newPhase);

        LOG.info("Phase advanced: {} -> {}", current, newPhase);
        return newPhase;
    }

    /**
     * Rollback to the previous phase.
     *
     * @return the new phase after rolling back
     * @throws IllegalStateException if already at the initial phase
     */
    public MigrationPhase rollbackPhase() {
        MigrationPhase current = router.getCurrentPhase();

        if (!current.canRollback()) {
            throw new IllegalStateException("Cannot rollback from phase: " + current);
        }

        router.rollbackPhase();
        MigrationPhase newPhase = router.getCurrentPhase();

        // Side effects
        onPhaseRolledBack(current, newPhase);

        LOG.info("Phase rolled back: {} -> {}", current, newPhase);
        return newPhase;
    }

    /**
     * Get the current migration phase.
     */
    public MigrationPhase getCurrentPhase() {
        return router.getCurrentPhase();
    }

    // ── Side effects on phase transitions ───────────────────────────

    private void onPhaseAdvanced(MigrationPhase from, MigrationPhase to) {
        switch (to) {
            case MIGRATION -> {
                LOG.info("Auto-starting migration engine on advance to MIGRATION");
                if (!migration.isRunning()) {
                    migration.start();
                }
            }
            case CUTOVER -> {
                LOG.info("Stopping migration engine on advance to CUTOVER");
                if (migration.isRunning()) {
                    migration.stop();
                }
            }
            default -> { /* no side effects for other transitions */ }
        }
    }

    private void onPhaseRolledBack(MigrationPhase from, MigrationPhase to) {
        if (from == MigrationPhase.MIGRATION) {
            LOG.info("Pausing migration engine on rollback from MIGRATION");
            if (migration.isRunning()) {
                migration.pause();
            }
        }
    }
}
