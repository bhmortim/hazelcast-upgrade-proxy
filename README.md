# Hazelcast Upgrade Proxy (HUP)

A zero-downtime migration proxy for Hazelcast, enabling seamless upgrades from Hazelcast IMDG 3.11 to Hazelcast Platform 5.x **without any application code changes**.

## The Problem

Hazelcast 3.x (Client Protocol 1.0) and Hazelcast 5.x (Client Protocol 2.0) are **completely incompatible** at the wire level. There is no official zero-downtime migration path — Hazelcast's own documentation recommends a full cluster shutdown to upgrade across major versions.

For organizations running Hazelcast 3.11 in production with strict uptime requirements, this is unacceptable.

## The Solution

HUP sits between your existing 3.x clients and both clusters, presenting a fully compliant Hazelcast 3.11 interface while managing:

- **Protocol translation** — speaks Protocol 1.0 to clients, uses native libraries for both cluster versions
- **Phased migration** — five operator-controlled phases from passthrough to full cutover
- **Dual-write** — writes to both clusters simultaneously during migration
- **Data migration** — bulk transfer of historical data with checkpointing and throttling
- **Validation** — continuous consistency checks with shadow reads
- **Zero code changes** — clients only update their connection address

```
┌──────────┐         ┌───────────────────────┐         ┌──────────────┐
│  3.x     │◄──────►│  Hazelcast Upgrade     │◄──────►│  Hazelcast   │
│  Clients │ Proto  │  Proxy (HUP)           │ Native │  3.11 Cluster│
│          │  1.0   │                         │  3.11  │              │
└──────────┘        │  • Phase-aware routing  │        └──────────────┘
                    │  • Dual-write executor  │
                    │  • Migration engine     │         ┌──────────────┐
                    │  • Validation engine    │◄──────►│  Hazelcast   │
                    │  • Admin REST API       │ Native │  5.x Cluster │
                    │  • Prometheus metrics   │  5.x   │              │
                    └───────────────────────┘         └──────────────┘
```

## Migration Phases

| Phase | Reads | Writes | Description |
|-------|-------|--------|-------------|
| **PASSTHROUGH** | 3.11 | 3.11 | Proxy in the data path, fully transparent |
| **DUAL_WRITE** | 3.11 | 3.11 + 5.x | New data flows to both clusters |
| **MIGRATION** | 3.11 | 3.11 + 5.x | Bulk data transfer from 3.11 → 5.x |
| **READ_FLIP** | 5.x | 3.11 + 5.x | Reads served from 5.x, shadow validation active |
| **CUTOVER** | 5.x | 5.x | 3.11 decommissioned |

All phase transitions are **operator-controlled** via the Admin API — they never advance automatically. Every transition has configurable safety gates that must pass before advancement is allowed.

## Quick Start

### Prerequisites

- Java 17+
- Docker & Docker Compose (for local development)

### Run with Docker Compose

```bash
# Clone the repository
git clone https://github.com/bhmortim/hazelcast-upgrade-proxy.git
cd hazelcast-upgrade-proxy

# Start the full stack: 3.11 cluster, 5.x cluster, and the proxy
docker compose up -d

# The proxy is now accepting connections on port 5701
# Admin API is available on port 8080
```

### Build from Source

```bash
# Build the shadow JAR
./gradlew :hup-core:shadowJar

# Run with default config
java -jar hup-core/build/libs/hup-core-0.1.0-SNAPSHOT.jar

# Run with custom config
java -jar hup-core/build/libs/hup-core-0.1.0-SNAPSHOT.jar /path/to/hup-config.yaml
```

### Connect Your 3.x Clients

The only change required on your existing clients — update the connection address:

```xml
<!-- Before: direct to 3.11 cluster -->
<hazelcast-client>
    <network>
        <cluster-members>
            <address>10.0.1.10:5701</address>
        </cluster-members>
    </network>
    <group>
        <name>production</name>
        <password>secret</password>
    </group>
</hazelcast-client>

<!-- After: connect through the proxy -->
<hazelcast-client>
    <network>
        <cluster-members>
            <address>proxy.internal:5701</address>
        </cluster-members>
        <smart-routing>false</smart-routing>
    </network>
    <group>
        <name>my-cluster</name>
        <password>my-password</password>
    </group>
</hazelcast-client>
```

**No application code changes required.**

## Admin API

The proxy exposes a REST API for operational control:

### Phase Management

```bash
# Check current phase
curl http://localhost:8080/api/v1/phase

# Check if gates pass for next phase
curl http://localhost:8080/api/v1/phase/gates

# Advance to next phase
curl -X POST http://localhost:8080/api/v1/phase/advance

# Rollback to previous phase
curl -X POST http://localhost:8080/api/v1/phase/rollback
```

### Migration Control

```bash
# Check migration progress
curl http://localhost:8080/api/v1/migration/status

# Pause migration
curl -X POST http://localhost:8080/api/v1/migration/pause

# Resume migration
curl -X POST http://localhost:8080/api/v1/migration/resume
```

### Validation

```bash
# Get latest validation report
curl http://localhost:8080/api/v1/validation/report

# Trigger immediate validation
curl -X POST http://localhost:8080/api/v1/validation/run
```

### Monitoring

```bash
# Health check
curl http://localhost:8080/api/v1/health

# Prometheus metrics
curl http://localhost:8080/api/v1/metrics

# Retry queue depth
curl http://localhost:8080/api/v1/retry-queue/depth
```

## Configuration

Configuration is loaded from a YAML file. See [`hup-core/src/main/resources/hup-config-default.yaml`](hup-core/src/main/resources/hup-config-default.yaml) for the full default configuration.

```yaml
proxy:
  bindAddress: "0.0.0.0"
  port: 5701
  adminPort: 8080
  authentication:
    groupName: "my-cluster"
    groupPassword: "my-password"

legacyCluster:
  addresses:
    - "10.0.1.10:5701"
    - "10.0.1.11:5701"
  groupName: "production"
  groupPassword: "secret"
  connectionTimeoutMs: 5000
  smartRouting: true

modernCluster:
  clusterName: "production-v2"
  addresses:
    - "10.0.2.10:5701"
    - "10.0.2.11:5701"
  connectionTimeoutMs: 5000

migration:
  enabled: true
  maps:
    - name: "orders"
      priority: 1
    - name: "sessions"
      priority: 2
  batchSize: 500
  entriesPerSecond: 10000
  concurrentPartitions: 4
  preserveTtl: true

validation:
  sampleRate: 0.01          # 1% of reads shadow-validated
  fullScanBeforeFlip: true
  mismatchThreshold: 0      # zero tolerance

dualWrite:
  retryQueueMaxDepth: 1000000
  retryBackoffInitialMs: 100
  retryBackoffMaxMs: 30000
  retryPersistencePath: "./data/retry-queue"

observability:
  metricsPort: 9090
  metricsPath: "/metrics"
```

## Supported Operations

### Tier 1 — Full Support (Map Operations)

| Operation | Read/Write | Dual-Write | Migration |
|-----------|-----------|------------|-----------|
| `get` | Read | N/A | N/A |
| `put` | Read+Write | Yes | Yes |
| `remove` | Read+Write | Yes | Yes |
| `set` | Write | Yes | N/A |
| `delete` | Write | Yes | N/A |
| `containsKey` | Read | N/A | N/A |
| `size` | Read | N/A | N/A |
| `isEmpty` | Read | N/A | N/A |
| `clear` | Write | Yes | N/A |
| `putIfAbsent` | Idempotent Write | Yes | N/A |
| `replace` | Read+Write | Yes | N/A |
| `replaceIfSame` | Read+Write | Yes | N/A |
| `removeIfSame` | Read+Write | Yes | N/A |
| `getAll` | Read | N/A | N/A |
| `putAll` | Write | Yes | Yes |
| `keySet` | Read | N/A | N/A |
| `values` | Read | N/A | N/A |
| `entrySet` | Read | N/A | N/A |

### Tier 2 — Classified (Routing-Aware)

MultiMap, Queue, List, Set, Topic, ReplicatedMap, Cache (JCache), AtomicLong — all operations are classified and routed correctly through the phase-aware routing engine.

### Client Lifecycle

| Operation | Handling |
|-----------|---------|
| Authentication | Validated locally by proxy |
| GetPartitions | Proxy returns itself as sole member |
| Ping | Handled locally |
| CreateProxy / DestroyProxy | No-op (transparent) |
| AddMembershipListener | Registration tracked locally |

## Project Structure

```
hazelcast-upgrade-proxy/
├── hup-api/                        # Pure interfaces (no Hazelcast dependency)
│   └── ClusterOperations.java      #   Cluster-neutral operation interface
│   └── MapScanResult.java          #   Migration scan result type
├── hup-legacy-client/              # Shaded Hazelcast 3.11 client
│   └── LegacyClusterClientImpl.java
├── hup-core/                       # Main proxy module
│   ├── protocol/v1/                #   Protocol 1.0 codec (Netty)
│   ├── server/                     #   TCP server + connection handler
│   ├── routing/                    #   Phase-aware routing engine
│   ├── dualwrite/                  #   Dual-write executor + retry queue
│   ├── migration/                  #   Bulk data migration engine
│   ├── validation/                 #   Consistency validation
│   ├── admin/                      #   REST API (Netty HTTP)
│   ├── metrics/                    #   Prometheus metrics (Micrometer)
│   └── config/                     #   YAML configuration
├── ARCHITECTURE.md                 # Deep technical architecture document
├── docs/
│   ├── runbook.md                  # Operator runbook
│   ├── protocol-reference.md       # Protocol 1.0 wire format reference
│   └── development.md             # Developer guide
├── Dockerfile                      # Multi-stage Docker build
└── docker-compose.yaml             # Full local development stack
```

## How It Works

### Serialized Data Pass-Through

The proxy **never deserializes application data**. Hazelcast's serialized `Data` format (partition-hash + serializer-type-id + payload) is identical across protocol versions. The proxy passes these opaque byte arrays between clients and clusters without understanding their contents.

This means:
- No application classes needed on the proxy classpath
- No serialization compatibility issues in the proxy itself
- Zero overhead from deserialization/reserialization

The 5.x cluster must have matching serialization factories (Portable, IdentifiedDataSerializable) registered.

### Classpath Isolation

Hazelcast 3.x and 5.x share the same `com.hazelcast.*` package names. HUP solves this via Gradle Shadow plugin:

- The `hup-legacy-client` module shades all `com.hazelcast.*` classes to `com.hup.shaded.hz3.*`
- The `hup-core` module uses the unshaded Hazelcast 5.x client directly
- No classpath conflicts at runtime

### Protocol 1.0 Server

The proxy implements a Netty-based server that speaks Hazelcast Client Protocol 1.0:

1. Accepts the 3-byte `CB2` handshake
2. Decodes messages with the fixed 18-byte header (little-endian)
3. Extracts operation semantics (map name, key, value, TTL)
4. Routes to the appropriate cluster(s) based on current phase
5. Encodes responses back in Protocol 1.0 format

## Metrics

All metrics use the `hup_` prefix and are available in Prometheus text format:

| Metric | Type | Description |
|--------|------|-------------|
| `hup_operations_total` | Counter | Operations by phase/cluster/service/operation/result |
| `hup_operation_latency` | Timer | Latency by phase/cluster/service/operation |
| `hup_secondary_write_failures_total` | Counter | Failed secondary writes during dual-write |
| `hup_retry_queue_depth` | Gauge | Current retry queue depth |
| `hup_migration_completed_partitions` | Gauge | Migration progress per map |
| `hup_migration_total_partitions` | Gauge | Total partitions per map |
| `hup_validation_samples_total` | Counter | Validation samples by map and match result |
| `hup_active_client_connections` | Gauge | Connected 3.x clients |

## Documentation

- [**ARCHITECTURE.md**](ARCHITECTURE.md) — Deep technical design: protocol details, component architecture, data flow diagrams, failure modes, risk register
- [**docs/runbook.md**](docs/runbook.md) — Step-by-step operator guide for running a production migration
- [**docs/protocol-reference.md**](docs/protocol-reference.md) — Hazelcast Client Protocol 1.0 wire format reference
- [**docs/development.md**](docs/development.md) — Developer setup, build instructions, testing guide

## Requirements

- **Java**: 17+ (built and tested with Eclipse Temurin)
- **Hazelcast Legacy**: 3.11.x (client library shaded at build time)
- **Hazelcast Modern**: 5.5.x (client library on classpath)
- **Clients**: Any Hazelcast 3.x client (Java, .NET, C++, Node.js, Python, Go)

## License

This project is provided as-is for the purpose of Hazelcast cluster migration.
