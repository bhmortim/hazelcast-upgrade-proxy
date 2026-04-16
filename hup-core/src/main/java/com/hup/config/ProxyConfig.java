package com.hup.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Jackson-deserializable configuration POJO for the Hazelcast Upgrade Proxy.
 * Loaded from YAML via Jackson ObjectMapper with YAML factory.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ProxyConfig {

    private static final Logger LOG = LoggerFactory.getLogger(ProxyConfig.class);
    private static final String DEFAULT_CONFIG_RESOURCE = "hup-config-default.yaml";

    @JsonProperty("proxy")
    private ProxySection proxy = new ProxySection();

    @JsonProperty("legacyCluster")
    private LegacyClusterSection legacyCluster = new LegacyClusterSection();

    @JsonProperty("modernCluster")
    private ModernClusterSection modernCluster = new ModernClusterSection();

    @JsonProperty("migration")
    private MigrationSection migration = new MigrationSection();

    @JsonProperty("validation")
    private ValidationSection validation = new ValidationSection();

    @JsonProperty("dualWrite")
    private DualWriteSection dualWrite = new DualWriteSection();

    @JsonProperty("observability")
    private ObservabilitySection observability = new ObservabilitySection();

    // ── Getters / Setters ────────────────────────────────────────────

    public ProxySection getProxy() { return proxy; }
    public void setProxy(ProxySection proxy) { this.proxy = proxy; }

    public LegacyClusterSection getLegacyCluster() { return legacyCluster; }
    public void setLegacyCluster(LegacyClusterSection legacyCluster) { this.legacyCluster = legacyCluster; }

    public ModernClusterSection getModernCluster() { return modernCluster; }
    public void setModernCluster(ModernClusterSection modernCluster) { this.modernCluster = modernCluster; }

    public MigrationSection getMigration() { return migration; }
    public void setMigration(MigrationSection migration) { this.migration = migration; }

    public ValidationSection getValidation() { return validation; }
    public void setValidation(ValidationSection validation) { this.validation = validation; }

    public DualWriteSection getDualWrite() { return dualWrite; }
    public void setDualWrite(DualWriteSection dualWrite) { this.dualWrite = dualWrite; }

    public ObservabilitySection getObservability() { return observability; }
    public void setObservability(ObservabilitySection observability) { this.observability = observability; }

    // ── Loading ──────────────────────────────────────────────────────

    /**
     * Load configuration from a YAML file at the given path.
     */
    public static ProxyConfig load(String path) throws IOException {
        LOG.info("Loading proxy configuration from {}", path);
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        try (InputStream in = Files.newInputStream(Path.of(path))) {
            return mapper.readValue(in, ProxyConfig.class);
        }
    }

    /**
     * Load default configuration from classpath resource {@value #DEFAULT_CONFIG_RESOURCE}.
     */
    public static ProxyConfig loadDefault() throws IOException {
        LOG.info("Loading default proxy configuration from classpath: {}", DEFAULT_CONFIG_RESOURCE);
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        try (InputStream in = ProxyConfig.class.getClassLoader().getResourceAsStream(DEFAULT_CONFIG_RESOURCE)) {
            if (in == null) {
                LOG.warn("Default config resource {} not found on classpath, returning defaults", DEFAULT_CONFIG_RESOURCE);
                return new ProxyConfig();
            }
            return mapper.readValue(in, ProxyConfig.class);
        }
    }

    // ── Nested configuration sections ────────────────────────────────

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ProxySection {

        private String bindAddress = "0.0.0.0";
        private int port = 5701;
        private int adminPort = 8080;
        private AuthenticationSection authentication = new AuthenticationSection();

        public String getBindAddress() { return bindAddress; }
        public void setBindAddress(String bindAddress) { this.bindAddress = bindAddress; }

        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }

        public int getAdminPort() { return adminPort; }
        public void setAdminPort(int adminPort) { this.adminPort = adminPort; }

        public AuthenticationSection getAuthentication() { return authentication; }
        public void setAuthentication(AuthenticationSection authentication) { this.authentication = authentication; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class AuthenticationSection {

        private String groupName;
        private String groupPassword;

        public String getGroupName() { return groupName; }
        public void setGroupName(String groupName) { this.groupName = groupName; }

        public String getGroupPassword() { return groupPassword; }
        public void setGroupPassword(String groupPassword) { this.groupPassword = groupPassword; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class LegacyClusterSection {

        private List<String> addresses = new ArrayList<>(List.of("127.0.0.1:5701"));
        private String groupName = "dev";
        private String groupPassword = "dev-pass";
        private int connectionTimeoutMs = 5000;
        private boolean smartRouting = true;

        public List<String> getAddresses() { return addresses; }
        public void setAddresses(List<String> addresses) { this.addresses = addresses; }

        public String getGroupName() { return groupName; }
        public void setGroupName(String groupName) { this.groupName = groupName; }

        public String getGroupPassword() { return groupPassword; }
        public void setGroupPassword(String groupPassword) { this.groupPassword = groupPassword; }

        public int getConnectionTimeoutMs() { return connectionTimeoutMs; }
        public void setConnectionTimeoutMs(int connectionTimeoutMs) { this.connectionTimeoutMs = connectionTimeoutMs; }

        public boolean isSmartRouting() { return smartRouting; }
        public void setSmartRouting(boolean smartRouting) { this.smartRouting = smartRouting; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ModernClusterSection {

        private String clusterName = "dev";
        private List<String> addresses = new ArrayList<>(List.of("127.0.0.1:5702"));
        private int connectionTimeoutMs = 5000;

        public String getClusterName() { return clusterName; }
        public void setClusterName(String clusterName) { this.clusterName = clusterName; }

        public List<String> getAddresses() { return addresses; }
        public void setAddresses(List<String> addresses) { this.addresses = addresses; }

        public int getConnectionTimeoutMs() { return connectionTimeoutMs; }
        public void setConnectionTimeoutMs(int connectionTimeoutMs) { this.connectionTimeoutMs = connectionTimeoutMs; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class MigrationSection {

        private boolean enabled = true;
        private List<MapConfig> maps = new ArrayList<>();
        private int batchSize = 500;
        private int entriesPerSecond = 10000;
        private int concurrentPartitions = 4;
        private boolean preserveTtl = true;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public List<MapConfig> getMaps() { return maps; }
        public void setMaps(List<MapConfig> maps) { this.maps = maps; }

        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }

        public int getEntriesPerSecond() { return entriesPerSecond; }
        public void setEntriesPerSecond(int entriesPerSecond) { this.entriesPerSecond = entriesPerSecond; }

        public int getConcurrentPartitions() { return concurrentPartitions; }
        public void setConcurrentPartitions(int concurrentPartitions) { this.concurrentPartitions = concurrentPartitions; }

        public boolean isPreserveTtl() { return preserveTtl; }
        public void setPreserveTtl(boolean preserveTtl) { this.preserveTtl = preserveTtl; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class MapConfig {

        private String name;
        private int priority;

        public MapConfig() {}

        public MapConfig(String name, int priority) {
            this.name = name;
            this.priority = priority;
        }

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }

        public int getPriority() { return priority; }
        public void setPriority(int priority) { this.priority = priority; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ValidationSection {

        private double sampleRate = 0.01;
        private boolean fullScanBeforeFlip = true;
        private int mismatchThreshold = 0;

        public double getSampleRate() { return sampleRate; }
        public void setSampleRate(double sampleRate) { this.sampleRate = sampleRate; }

        public boolean isFullScanBeforeFlip() { return fullScanBeforeFlip; }
        public void setFullScanBeforeFlip(boolean fullScanBeforeFlip) { this.fullScanBeforeFlip = fullScanBeforeFlip; }

        public int getMismatchThreshold() { return mismatchThreshold; }
        public void setMismatchThreshold(int mismatchThreshold) { this.mismatchThreshold = mismatchThreshold; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class DualWriteSection {

        private int retryQueueMaxDepth = 1_000_000;
        private long retryBackoffInitialMs = 100;
        private long retryBackoffMaxMs = 30_000;
        private String retryPersistencePath = "/var/hup/retry-queue";

        public int getRetryQueueMaxDepth() { return retryQueueMaxDepth; }
        public void setRetryQueueMaxDepth(int retryQueueMaxDepth) { this.retryQueueMaxDepth = retryQueueMaxDepth; }

        public long getRetryBackoffInitialMs() { return retryBackoffInitialMs; }
        public void setRetryBackoffInitialMs(long retryBackoffInitialMs) { this.retryBackoffInitialMs = retryBackoffInitialMs; }

        public long getRetryBackoffMaxMs() { return retryBackoffMaxMs; }
        public void setRetryBackoffMaxMs(long retryBackoffMaxMs) { this.retryBackoffMaxMs = retryBackoffMaxMs; }

        public String getRetryPersistencePath() { return retryPersistencePath; }
        public void setRetryPersistencePath(String retryPersistencePath) { this.retryPersistencePath = retryPersistencePath; }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class ObservabilitySection {

        private int metricsPort = 9090;
        private String metricsPath = "/metrics";

        public int getMetricsPort() { return metricsPort; }
        public void setMetricsPort(int metricsPort) { this.metricsPort = metricsPort; }

        public String getMetricsPath() { return metricsPath; }
        public void setMetricsPath(String metricsPath) { this.metricsPath = metricsPath; }
    }

    @Override
    public String toString() {
        return "ProxyConfig{" +
                "proxy=" + proxy.bindAddress + ":" + proxy.port +
                ", legacyCluster=" + legacyCluster.addresses +
                ", modernCluster=" + modernCluster.addresses +
                ", migration.enabled=" + migration.enabled +
                '}';
    }
}
