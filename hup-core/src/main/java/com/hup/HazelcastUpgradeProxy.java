package com.hup;

import com.hup.admin.AdminApiServer;
import com.hup.admin.GateChecker;
import com.hup.admin.PhaseController;
import com.hup.cluster.ClusterHealthMonitor;
import com.hup.cluster.ClusterOperations;
import com.hup.cluster.legacy.LegacyClusterClientImpl;
import com.hup.cluster.modern.ModernClusterClient;
import com.hup.config.ProxyConfig;
import com.hup.dualwrite.DualWriteExecutor;
import com.hup.dualwrite.RetryQueue;
import com.hup.metrics.ProxyMetrics;
import com.hup.migration.MigrationEngine;
import com.hup.routing.RoutingEngine;
import com.hup.server.ProxyServer;
import com.hup.validation.ShadowReadValidator;
import com.hup.validation.ValidationEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Main entry point for the Hazelcast Upgrade Proxy.
 *
 * <p>Wires together all components: cluster clients, routing engine, dual-write
 * executor, migration engine, validation engine, admin API, and proxy server.
 * Manages lifecycle and orderly shutdown.</p>
 */
public class HazelcastUpgradeProxy {

    private static final Logger LOG = LoggerFactory.getLogger(HazelcastUpgradeProxy.class);

    private static final String BANNER = """

             _   _ _   _ ____
            | | | | | | |  _ \\
            | |_| | | | | |_) |
            |  _  | |_| |  __/
            |_| |_|\\___/|_|

            Hazelcast Upgrade Proxy v0.1.0
            """;

    public static void main(String[] args) {
        LOG.info(BANNER);

        try {
            // 1. Load configuration
            ProxyConfig config = loadConfig(args);
            LOG.info("Configuration loaded: {}", config);

            // 2. Create metrics
            ProxyMetrics metrics = new ProxyMetrics();

            // 3. Create and connect legacy cluster client
            ClusterOperations legacyCluster = createLegacyClient(config);
            legacyCluster.connect();
            LOG.info("Legacy cluster connected");

            // 4. Create modern cluster client (connect later when advancing to DUAL_WRITE)
            ClusterOperations modernCluster = createModernClient(config);
            // Eagerly connect modern cluster so health checks and dual-write work
            try {
                modernCluster.connect();
                LOG.info("Modern cluster connected");
            } catch (Exception e) {
                LOG.warn("Modern cluster not available at startup (will retry on phase advance): {}", e.getMessage());
            }

            // 5. Create routing engine
            RoutingEngine routingEngine = new RoutingEngine();

            // 6. Create retry queue and dual-write executor
            RetryQueue retryQueue = new RetryQueue(
                    modernCluster, metrics,
                    config.getDualWrite().getRetryQueueMaxDepth(),
                    config.getDualWrite().getRetryBackoffInitialMs(),
                    config.getDualWrite().getRetryBackoffMaxMs()
            );
            retryQueue.start();

            DualWriteExecutor dualWriteExecutor = new DualWriteExecutor(
                    legacyCluster, modernCluster, retryQueue, metrics
            );

            // 7. Create migration engine, validation engine, shadow read validator
            MigrationEngine migrationEngine = new MigrationEngine(
                    legacyCluster, modernCluster, config, metrics
            );

            ValidationEngine validationEngine = new ValidationEngine(
                    legacyCluster, modernCluster, config, metrics
            );

            ShadowReadValidator shadowReadValidator = new ShadowReadValidator(
                    legacyCluster, modernCluster, metrics,
                    config.getValidation().getSampleRate()
            );

            // 8. Create cluster health monitor
            ClusterHealthMonitor healthMonitor = new ClusterHealthMonitor(legacyCluster, modernCluster);

            // 9. Create gate checker, phase controller, and admin API server
            GateChecker gateChecker = new GateChecker(
                    healthMonitor, migrationEngine, validationEngine, retryQueue
            );

            PhaseController phaseController = new PhaseController(
                    routingEngine, gateChecker, migrationEngine
            );

            AdminApiServer adminServer = new AdminApiServer(
                    config, phaseController, migrationEngine, validationEngine,
                    metrics, healthMonitor, retryQueue
            );

            // 10. Create and start proxy server
            ProxyServer proxyServer = new ProxyServer(
                    config, legacyCluster, modernCluster,
                    routingEngine, dualWriteExecutor, metrics
            );
            proxyServer.start();

            // 11. Start admin API server
            adminServer.start();

            // 12. Register shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                LOG.info("Shutdown hook triggered, stopping services...");
                try {
                    proxyServer.stop();
                    LOG.info("Proxy server stopped");
                } catch (Exception e) {
                    LOG.error("Error stopping proxy server", e);
                }
                try {
                    adminServer.stop();
                    LOG.info("Admin server stopped");
                } catch (Exception e) {
                    LOG.error("Error stopping admin server", e);
                }
                try {
                    migrationEngine.stop();
                    LOG.info("Migration engine stopped");
                } catch (Exception e) {
                    LOG.error("Error stopping migration engine", e);
                }
                try {
                    retryQueue.stop();
                    LOG.info("Retry queue stopped");
                } catch (Exception e) {
                    LOG.error("Error stopping retry queue", e);
                }
                try {
                    healthMonitor.close();
                    LOG.info("Health monitor closed");
                } catch (Exception e) {
                    LOG.error("Error closing health monitor", e);
                }
                try {
                    legacyCluster.shutdown();
                    LOG.info("Legacy cluster client shut down");
                } catch (Exception e) {
                    LOG.error("Error shutting down legacy cluster", e);
                }
                try {
                    modernCluster.shutdown();
                    LOG.info("Modern cluster client shut down");
                } catch (Exception e) {
                    LOG.error("Error shutting down modern cluster", e);
                }
                LOG.info("Shutdown complete");
            }, "hup-shutdown"));

            // 13. Log startup summary
            LOG.info("Hazelcast Upgrade Proxy started successfully");
            LOG.info("  Phase:      {}", routingEngine.getCurrentPhase());
            LOG.info("  Proxy port: {}", config.getProxy().getPort());
            LOG.info("  Admin port: {}", config.getProxy().getAdminPort());
            LOG.info("  Legacy:     {}", config.getLegacyCluster().getAddresses());
            LOG.info("  Modern:     {}", config.getModernCluster().getAddresses());

        } catch (Exception e) {
            LOG.error("Failed to start Hazelcast Upgrade Proxy", e);
            System.exit(1);
        }
    }

    private static ProxyConfig loadConfig(String[] args) throws IOException {
        if (args.length > 0) {
            return ProxyConfig.load(args[0]);
        }
        return ProxyConfig.loadDefault();
    }

    private static ClusterOperations createLegacyClient(ProxyConfig config) {
        var legacy = config.getLegacyCluster();
        return new LegacyClusterClientImpl(
                legacy.getAddresses(),
                legacy.getGroupName(),
                legacy.getGroupPassword(),
                legacy.isSmartRouting(),
                legacy.getConnectionTimeoutMs()
        );
    }

    private static ClusterOperations createModernClient(ProxyConfig config) {
        var modern = config.getModernCluster();
        return new ModernClusterClient(
                modern.getClusterName(),
                modern.getAddresses(),
                modern.getConnectionTimeoutMs()
        );
    }
}
