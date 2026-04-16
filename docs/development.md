# Developer Guide

## Prerequisites

- **Java 17+** (Eclipse Temurin recommended)
- **Docker** (for running test clusters)
- Git

No global Gradle installation is needed — the project includes a Gradle wrapper.

## Building

```bash
# Full build (compile + shadow JAR)
./gradlew :hup-core:shadowJar

# Compile only (faster, no fat JAR)
./gradlew compileJava

# Clean build
./gradlew clean :hup-core:shadowJar
```

The shadow JAR is produced at:
```
hup-core/build/libs/hup-core-0.1.0-SNAPSHOT.jar
```

## Project Structure

The project uses a multi-module Gradle build with three modules:

### `hup-api`
Pure Java interfaces with no external dependencies. Defines `ClusterOperations` (the cluster-neutral operation interface) and `MapScanResult`.

All keys and values are `byte[]` — the proxy never deserializes application data.

### `hup-legacy-client`
Implements `ClusterOperations` using the Hazelcast 3.11 client library. Uses the Gradle Shadow plugin to shade all `com.hazelcast.*` classes to `com.hup.shaded.hz3.*`, avoiding classpath conflicts with the 5.x library.

**Important**: Write code using standard `com.hazelcast.*` imports. The Shadow plugin rewrites them at build time.

### `hup-core`
The main proxy module containing:

| Package | Responsibility |
|---------|---------------|
| `com.hup.protocol.v1` | Protocol 1.0 Netty codec (decoder, encoder, message types) |
| `com.hup.protocol` | Operation classification and parsed operation types |
| `com.hup.server` | Netty TCP server accepting 3.x client connections |
| `com.hup.routing` | Phase-aware routing engine |
| `com.hup.cluster.modern` | Hazelcast 5.x client (unshaded) |
| `com.hup.dualwrite` | Dual-write executor and retry queue |
| `com.hup.migration` | Bulk data migration engine |
| `com.hup.validation` | Consistency validation |
| `com.hup.admin` | REST API (Netty HTTP) |
| `com.hup.metrics` | Prometheus metrics (Micrometer) |
| `com.hup.config` | YAML configuration (Jackson) |

## Running Locally

### Start Test Clusters

```bash
docker compose up -d hazelcast-legacy hazelcast-modern
```

This starts:
- Hazelcast 3.11.7 on `localhost:5801`
- Hazelcast 5.5 on `localhost:5802`

### Run the Proxy

```bash
# Build first
./gradlew :hup-core:shadowJar

# Run with default config (connects to localhost test clusters)
java -jar hup-core/build/libs/hup-core-0.1.0-SNAPSHOT.jar
```

The proxy starts on:
- **Port 5701** — Protocol 1.0 client connections
- **Port 8080** — Admin REST API

### Test with a 3.x Client

```java
ClientConfig config = new ClientConfig();
config.setGroupConfig(new GroupConfig("dev", "dev-pass"));
config.getNetworkConfig().addAddress("127.0.0.1:5701");
config.getNetworkConfig().setSmartRouting(false);

HazelcastInstance client = HazelcastClient.newHazelcastClient(config);
IMap<String, String> map = client.getMap("test");
map.put("key1", "value1");
System.out.println(map.get("key1")); // → "value1"
```

## Key Design Decisions

### Why Netty for the Protocol 1.0 Server?

The proxy needs to accept raw Protocol 1.0 TCP connections. There is no Hazelcast library that provides a Protocol 1.0 *server* — only clients. So we implement the server codec directly using Netty, which gives us full control over the wire format and excellent performance.

### Why Shadow/Shade the 3.11 Client?

Both the 3.11 and 5.x client libraries use the `com.hazelcast.*` package namespace. Without shading, they'd conflict on the classpath. The Shadow plugin relocates all 3.11 classes to `com.hup.shaded.hz3.*`, allowing both to coexist.

### Why Opaque Data Blobs?

The proxy passes serialized `Data` bytes through without deserialization. This:
1. Eliminates the need for application classes on the proxy classpath
2. Avoids serialization/deserialization overhead
3. Works correctly because `Data` is already a `Data` instance inside the Hazelcast serialization service (it returns it as-is, no double-wrapping)

### Why Operator-Controlled Phase Transitions?

Automatic phase transitions would be dangerous in production. Each phase change has different failure modes and operational implications. Operators should verify health, review metrics, and make an informed decision before advancing.

## Adding Support for New Operations

To add support for a new Protocol 1.0 message type:

1. **Add the constant** in `MessageTypes.java`:
   ```java
   public static final int MAP_NEW_OP = 0x01XX;
   ```

2. **Classify it** in `OperationClassifier.java`:
   ```java
   register(READ, MessageTypes.MAP_NEW_OP);  // or WRITE, READ_WRITE, etc.
   ```

3. **Parse the payload** in `ClientConnectionHandler.parseMapOperation()`:
   ```java
   case MessageTypes.MAP_NEW_OP -> {
       name = reader.readString();
       keyData = reader.readData();
       // ... read fields per the protocol spec
   }
   ```

4. **Handle the response** in `ClientConnectionHandler.handleMapOperation()`:
   ```java
   case MessageTypes.MAP_NEW_OP -> {
       byte[] result = executeOnTarget(decision, op, client -> client.mapNewOp(op.name(), op.keyData()));
       sendDataResponse(ctx, op, result);
   }
   ```

5. **Add to `ClusterOperations`** interface and both implementations if needed.

## Dependencies

| Dependency | Version | Purpose |
|-----------|---------|---------|
| Hazelcast Client 3.11 | 3.11.7 | Legacy cluster connectivity (shaded) |
| Hazelcast Platform 5.x | 5.5.0 | Modern cluster connectivity |
| Netty | 4.1.108 | Protocol 1.0 server + Admin HTTP |
| Jackson | 2.17.0 | YAML config parsing + JSON API responses |
| Micrometer | 1.12.4 | Prometheus metrics |
| SLF4J + Logback | 2.0.12 / 1.5.3 | Logging |

## Testing

### Unit Tests

```bash
./gradlew test
```

### Integration Tests (with Docker)

```bash
# Start test clusters
docker compose up -d hazelcast-legacy hazelcast-modern

# Run integration tests
./gradlew :hup-core:test --tests "*integration*"
```

### Protocol Conformance Testing

Record real Protocol 1.0 traffic using `tcpdump`:

```bash
tcpdump -i any -w capture.pcap port 5701
```

Replay against the proxy's Protocol 1.0 decoder to verify every message parses correctly.

### Load Testing

Use a 3.x client to generate sustained load through the proxy:

```bash
# Target: 10,000 ops/sec through all phases
# Monitor: hup_operation_latency p99 < 2ms
# Monitor: hup_operations_total rate matches expected throughput
```
