# Hazelcast Upgrade Proxy — Architecture Design

## Executive Summary

The Hazelcast Upgrade Proxy (HUP) provides a zero-downtime migration path from Hazelcast 3.11 (IMDG) to Hazelcast 5.6 (Platform). It sits between existing 3.x clients and both clusters, presenting a fully compliant Hazelcast 3.11 client protocol interface while internally managing dual-cluster connectivity, protocol translation, phased traffic routing, data migration, and validation.

**The core challenge**: Hazelcast 3.x uses Client Protocol 1.0 (single-frame, 18-byte fixed header) and Hazelcast 5.x uses Client Protocol 2.0 (multi-frame, 6-byte frame headers). These are **completely incompatible** — no backward compatibility exists. The proxy must bridge this gap transparently.

```
┌──────────────────────────────────────────────────────────────────────┐
│                        HAZELCAST UPGRADE PROXY                       │
│                                                                      │
│  ┌────────────┐   ┌────────────┐   ┌──────────┐   ┌──────────────┐ │
│  │ Protocol   │   │  Routing   │   │ Protocol │   │ Hazelcast    │ │
│  │ 1.0 Server │──▶│  Engine    │──▶│ 2.0 Xlat │──▶│ 5.6 Cluster  │ │
│  │ (accepts   │   │ (phase-    │   │          │   │              │ │
│  │  3.x       │   │  aware)    │──▶│ Protocol │──▶│ Hazelcast    │ │
│  │  clients)  │   │            │   │ 1.0 Fwd  │   │ 3.11 Cluster │ │
│  └────────────┘   └────────────┘   └──────────┘   └──────────────┘ │
│                                                                      │
│  ┌────────────┐   ┌────────────┐   ┌──────────────────────────────┐ │
│  │ Migration  │   │ Validation │   │        Admin API             │ │
│  │ Engine     │   │ Engine     │   │   (phase control, metrics)   │ │
│  └────────────┘   └────────────┘   └──────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 1. Migration Phases

The proxy operates in five discrete phases. Phase transitions are operator-controlled via the Admin API, never automatic — every transition requires explicit confirmation.

```
Phase 0          Phase 1           Phase 2           Phase 3          Phase 4
PASSTHROUGH      DUAL-WRITE        MIGRATION         READ-FLIP        CUTOVER
───────────►     ───────────►      ───────────►      ───────────►     ──────►

R: 3.11          R: 3.11           R: 3.11           R: 5.6           R: 5.6
W: 3.11          W: 3.11 + 5.6    W: 3.11 + 5.6    W: 3.11 + 5.6   W: 5.6
                                   + bulk migrate    + validation
```

### Phase 0 — PASSTHROUGH
- Proxy accepts 3.x client connections on Protocol 1.0.
- All reads and writes forwarded to 3.11 cluster (Protocol 1.0 passthrough).
- No connection to 5.6 cluster yet.
- **Purpose**: Establish proxy in the data path, validate it is transparent.
- **Entry gate**: Clients reconnected through proxy, health checks green.

### Phase 1 — DUAL-WRITE
- Proxy establishes connections to 5.6 cluster (as a Protocol 2.0 client).
- **Reads**: Served from 3.11 only.
- **Writes**: Sent to 3.11 (primary) AND 5.6 (secondary) concurrently.
- The write to 3.11 is the **authoritative** path — its response is returned to the client. The 5.6 write is fire-and-confirm (failures are logged and retried, but do not block the client response).
- **Purpose**: New data starts flowing to 5.6. Validates write-path translation works.
- **Entry gate**: 5.6 cluster healthy, protocol translation validated on staging.
- **Rollback**: Disable 5.6 writes, revert to Phase 0.

### Phase 2 — MIGRATION
- Dual-write continues (same as Phase 1).
- **Additionally**, the Migration Engine performs bulk data transfer from 3.11 → 5.6 for all pre-existing data that was written before Phase 1.
- Migration is incremental, per-map, partition-by-partition.
- Writes that arrive during migration for already-migrated keys are handled via the ongoing dual-write (no conflict).
- **Purpose**: Bring 5.6 to full data parity with 3.11.
- **Entry gate**: Phase 1 stable, dual-write error rate below threshold.
- **Exit gate**: Migration Engine reports 100% of maps/partitions migrated. Validation Engine confirms key counts and checksums match.

### Phase 3 — READ-FLIP
- **Reads**: Served from 5.6 (primary).
- **Writes**: Still sent to BOTH 3.11 and 5.6. Now 5.6 is the authoritative write path — its response is returned to the client. 3.11 write is secondary.
- The Validation Engine runs continuous consistency checks (sampling reads from both clusters, comparing responses).
- **Purpose**: Validate 5.6 serves correct data under production read load.
- **Entry gate**: Migration complete, validation checksums pass.
- **Rollback**: Flip reads back to 3.11 (revert to Phase 2 posture).

### Phase 4 — CUTOVER
- **Reads**: 5.6 only.
- **Writes**: 5.6 only. 3.11 writes disabled.
- 3.11 cluster connections drained and closed.
- **Purpose**: Final state — 3.11 can be decommissioned.
- **Entry gate**: Operator confirms validation is satisfactory. Minimum soak time elapsed.
- **Rollback**: Re-enable 3.11 connections and dual-write (revert to Phase 3). Only possible if 3.11 cluster is still running.

---

## 2. Component Architecture

### 2.1 Client-Facing Server (Protocol 1.0 Acceptor)

The proxy presents itself as a Hazelcast 3.11 cluster member to connecting clients.

**Responsibilities:**
- Listen on TCP port (default 5701+, configurable).
- Accept the 3-byte Protocol 1.0 handshake (`CB2` = `0x43 0x42 0x32`).
- Parse Protocol 1.0 messages: fixed 18-byte header + payload.
- Handle authentication using `GroupConfig` (group-name + group-password).
- Respond to cluster discovery/topology queries — present proxy as a single-member cluster (unisocket mode from the client's perspective), or simulate multiple members for smart-routing clients.
- Maintain per-connection state: client UUID, authenticated identity, active listeners, correlation ID mapping.

**Protocol 1.0 Message Header (18 bytes):**
```
┌───────────┬─────────┬───────┬──────┬────────────────┬──────────────┬─────────────┐
│ Frame Size│ Version │ Flags │ Type │ Correlation ID │ Partition ID │ Data Offset │
│  int32    │  uint8  │ uint8 │uint16│    uint32      │    int32     │   uint16    │
│  4 bytes  │ 1 byte  │ 1 byte│2 byte│   4 bytes      │   4 bytes    │  2 bytes    │
└───────────┴─────────┴───────┴──────┴────────────────┴──────────────┴─────────────┘
```

**Client Authentication Flow:**
```
Client                          Proxy
  │                               │
  │──── TCP connect ─────────────▶│
  │──── "CB2" (3 bytes) ────────▶│  ← Protocol 1.0 handshake
  │──── AuthenticationRequest ──▶│  ← Contains: groupName, groupPassword,
  │                               │     clientType, serializationVersion, clientUuid
  │                               │
  │    [Proxy validates credentials against its config]
  │                               │
  │◀─── AuthenticationResponse ──│  ← Contains: status, address, uuid,
  │                               │     ownerConnectionId, serializationVersion,
  │                               │     serverHazelcastVersion="3.11",
  │                               │     memberList (proxy as sole member)
  │                               │
  │──── AddMembershipListener ──▶│  ← Client registers for topology updates
  │◀─── RegistrationResponse ───│
  │                               │
  │──── GetPartitions ──────────▶│  ← Client requests partition table
  │◀─── PartitionResponse ──────│  ← All partitions mapped to proxy address
```

**Smart vs Unisocket Routing Facade:**

The simplest approach is **unisocket mode**: the proxy presents itself as a single cluster member. All 271 partitions (default) map to the proxy's address. This avoids the complexity of simulating multiple cluster members.

For smart-routing clients that expect to connect to multiple members, the proxy can open multiple listener ports and present each as a distinct member. However, this adds significant complexity for minimal benefit. **Recommendation: enforce unisocket semantics at the proxy.**

If a 3.x client is configured with smart routing, it will attempt to open connections to all advertised members. The proxy should advertise only its own address, forcing the client into a de-facto unisocket mode.

### 2.2 Legacy Cluster Connector (Protocol 1.0 Client)

Connects to the actual Hazelcast 3.11 cluster as a standard 3.x client.

**Implementation approach**: Embed or wrap the official Hazelcast 3.11 Java client library. This avoids re-implementing the Protocol 1.0 client codec and gives full compatibility (smart routing, partition awareness, near-cache support, retry logic, reconnection).

**Responsibilities:**
- Maintain connection pool to all 3.11 cluster members.
- Route operations to the correct partition owner (smart routing).
- Handle cluster topology changes, member joins/leaves.
- Expose a programmatic API for the Routing Engine to invoke operations.

```java
// Conceptual interface
interface LegacyClusterClient {
    // Core map operations
    Data mapGet(String mapName, Data key);
    Data mapPut(String mapName, Data key, Data value, long ttl);
    Data mapRemove(String mapName, Data key);
    boolean mapContainsKey(String mapName, Data key);

    // Iteration (for migration)
    Iterator<Map.Entry<Data, Data>> mapIterator(String mapName, int partitionId);

    // Listener management
    UUID addMapListener(String mapName, MapListener listener);
    void removeMapListener(UUID registrationId);

    // Partition info
    int getPartitionCount();
    int getPartitionId(Data key);

    // Lifecycle
    void connect(GroupConfig groupConfig);
    void shutdown();
    boolean isConnected();
}
```

### 2.3 Modern Cluster Connector (Protocol 2.0 Client)

Connects to the Hazelcast 5.6 cluster as a standard 5.x client.

**Implementation approach**: Embed or wrap the official Hazelcast 5.6 Java client library.

**Responsibilities:**
- Same as Legacy Cluster Connector, but for 5.6.
- Handle Protocol 2.0 multi-frame message encoding.
- Participate in Compact Serialization schema exchange if needed (though for migration, data is passed as opaque `Data` blobs).

```java
interface ModernClusterClient {
    // Same operation interface as LegacyClusterClient
    Data mapGet(String mapName, Data key);
    Data mapPut(String mapName, Data key, Data value, long ttl);
    Data mapRemove(String mapName, Data key);
    // ... etc

    void connect(ClientConfig config);
    void shutdown();
    boolean isConnected();
}
```

**Critical Detail — Serialized Data Blob Compatibility:**

Hazelcast's serialized `Data` format is:
```
┌────────────────┬───────────────────┬─────────┐
│ Partition Hash │ Serializer Type ID│ Payload │
│    int32       │      int32        │ byte[]  │
│   4 bytes      │     4 bytes       │ varies  │
└────────────────┴───────────────────┴─────────┘
```

The `Data` blob is the **same binary format** across Protocol 1.0 and 2.0 — it's the payload encapsulation that differs. The proxy can treat `Data` blobs as opaque byte arrays and pass them between clusters without deserializing. This is critical for correctness: the proxy does NOT need to understand Portable, DataSerializable, or any application serialization format.

**However**, the 5.6 cluster must be configured to understand the serialization formats used by the 3.11 data. This means:
- If 3.11 uses Portable serialization: 5.6 must have the same Portable factories registered.
- If 3.11 uses IdentifiedDataSerializable: 5.6 must have the same factories.
- If 3.11 uses Java Serialization: 5.6 must allow it (disabled by default in 5.x — requires explicit allowlisting).

### 2.4 Protocol Translator

The most complex component. Translates between Protocol 1.0 and Protocol 2.0 message formats.

**When is translation needed?**

In the recommended architecture (embedding official client libraries), the Protocol Translator is NOT a wire-level translator. Instead, it operates at the **semantic level**:

1. The Client-Facing Server parses Protocol 1.0 messages and extracts the operation intent (e.g., "Map.put on map 'orders', key=..., value=..., ttl=60s").
2. The Routing Engine decides where to send it.
3. The appropriate Cluster Connector invokes the operation using its native client library.
4. The response is received via the native client library.
5. The Client-Facing Server encodes the response back into Protocol 1.0 format for the client.

This means the proxy needs a **message codec** for Protocol 1.0 only (the client-facing side). The cluster-facing side uses the native client libraries, which handle their own protocol encoding.

```
                Protocol 1.0                  Java API                  Protocol 2.0
  3.x Client ◄──────────────► Proxy Codec ◄──────────────► 5.6 Client Lib ◄──────────► 5.6 Cluster
                                    │
                                    │         Java API                  Protocol 1.0
                                    └────────────────────► 3.11 Client Lib ◄─────────► 3.11 Cluster
```

**Protocol 1.0 Codec — Message Type Mapping:**

The proxy must decode Protocol 1.0 message types. The type field is `(serviceID << 8) | methodID`:

| Service | ID | Key Operations |
|---------|-----|---------------|
| Client | 0x00 | authentication (0x0002), addMembershipListener, getPartitions, ping |
| Map | 0x01 | put (0x0101), get (0x0102), remove (0x0103), containsKey (0x0106), putAll (0x0113), getAll (0x0117), addEntryListener (0x0119), etc. |
| MultiMap | 0x02 | put, get, remove, etc. |
| Queue | 0x03 | offer, poll, peek, etc. |
| Topic | 0x04 | publish, addMessageListener |
| List | 0x05 | add, get, remove, etc. |
| Set | 0x06 | add, contains, remove, etc. |
| Lock | 0x07 | lock, unlock, tryLock |
| AtomicLong | 0x09 | get, addAndGet, compareAndSet |
| Semaphore | 0x0D | acquire, release |
| ReplicatedMap | 0x0E | put, get, remove, etc. |
| Cache | 0x13 | get, put, remove (JCache) |
| Ringbuffer | 0x17 | add, readOne, readMany |

**Operation Classification (Read vs Write):**

Each operation must be classified as a read or write for routing purposes:

```java
enum OperationType {
    READ,           // get, contains, size, iterator, etc.
    WRITE,          // put, remove, set, replace, clear, etc.
    READ_WRITE,     // getAndPut, getAndRemove, replace-if-equal
    LISTENER,       // addEntryListener, addMessageListener
    LIFECYCLE,      // authentication, ping, getPartitions, addMembershipListener
    IDEMPOTENT_WRITE // putIfAbsent — safe to dual-write
}
```

For `READ_WRITE` operations (e.g., `Map.getAndPut`):
- The return value (the "get" part) comes from the authoritative cluster for the current phase.
- The write is applied to both clusters during dual-write phases.

### 2.5 Routing Engine

The central decision-maker. Given an incoming operation and the current phase, determines which cluster(s) receive it and which response to return.

```java
class RoutingEngine {
    private volatile MigrationPhase currentPhase;

    RoutingDecision route(ParsedOperation op) {
        return switch (currentPhase) {
            case PASSTHROUGH -> new RoutingDecision(
                Target.LEGACY_ONLY,
                AuthoritativeSource.LEGACY
            );

            case DUAL_WRITE, MIGRATION -> switch (op.type()) {
                case READ      -> new RoutingDecision(Target.LEGACY_ONLY, AuthoritativeSource.LEGACY);
                case WRITE     -> new RoutingDecision(Target.BOTH, AuthoritativeSource.LEGACY);
                case READ_WRITE-> new RoutingDecision(Target.BOTH, AuthoritativeSource.LEGACY);
                case LISTENER  -> new RoutingDecision(Target.LEGACY_ONLY, AuthoritativeSource.LEGACY);
                case LIFECYCLE -> new RoutingDecision(Target.PROXY_HANDLED, AuthoritativeSource.PROXY);
                case IDEMPOTENT_WRITE -> new RoutingDecision(Target.BOTH, AuthoritativeSource.LEGACY);
            };

            case READ_FLIP -> switch (op.type()) {
                case READ      -> new RoutingDecision(Target.MODERN_ONLY, AuthoritativeSource.MODERN);
                case WRITE     -> new RoutingDecision(Target.BOTH, AuthoritativeSource.MODERN);
                case READ_WRITE-> new RoutingDecision(Target.BOTH, AuthoritativeSource.MODERN);
                case LISTENER  -> new RoutingDecision(Target.MODERN_ONLY, AuthoritativeSource.MODERN);
                case LIFECYCLE -> new RoutingDecision(Target.PROXY_HANDLED, AuthoritativeSource.PROXY);
                case IDEMPOTENT_WRITE -> new RoutingDecision(Target.BOTH, AuthoritativeSource.MODERN);
            };

            case CUTOVER -> new RoutingDecision(
                Target.MODERN_ONLY,
                AuthoritativeSource.MODERN
            );
        };
    }
}

record RoutingDecision(
    Target target,                    // Where to send
    AuthoritativeSource authority     // Whose response to return
) {}

enum Target { LEGACY_ONLY, MODERN_ONLY, BOTH, PROXY_HANDLED }
enum AuthoritativeSource { LEGACY, MODERN, PROXY }
```

### 2.6 Dual-Write Executor

Handles the mechanics of writing to two clusters concurrently during Phases 1-3.

```
                    ┌─────────────────────────────┐
                    │       Dual-Write Executor    │
                    │                              │
    Write Op ──────▶│  ┌─────────┐  ┌──────────┐  │
                    │  │ Primary │  │Secondary │  │
                    │  │ Write   │  │ Write    │  │
                    │  │ (sync)  │  │ (async)  │  │
                    │  └────┬────┘  └────┬─────┘  │
                    │       │            │         │
                    │       ▼            ▼         │
                    │  ┌─────────┐  ┌──────────┐  │
                    │  │ Return  │  │  Log &   │  │
                    │  │ to      │  │  Retry   │  │
                    │  │ client  │  │  Queue   │  │
                    │  └─────────┘  └──────────┘  │
                    └─────────────────────────────┘
```

**Write ordering guarantees:**

1. The **primary** write (authoritative cluster) is synchronous — the client blocks until it completes.
2. The **secondary** write is asynchronous — dispatched concurrently but its result does not gate the client response.
3. If the secondary write fails, it is enqueued for retry with exponential backoff.
4. A persistent retry queue (backed by a local WAL or embedded store like RocksDB) ensures no writes are lost during transient 5.6 outages.

**Conflict handling:**

Since the proxy is the sole writer to both clusters (clients don't write directly), write ordering is naturally consistent. However, edge cases exist:

- **Concurrent writes to the same key**: The proxy serializes writes per-key using a striped lock (partition-based). Writes to the same partition are ordered.
- **TTL/Expiry divergence**: If a key expires on 3.11 but not yet on 5.6 (due to clock skew), a read on 5.6 may return data that 3.11 considers expired. Mitigation: the proxy uses the Hazelcast `Data` blob's TTL metadata and explicitly sets TTL on both clusters.
- **Secondary write retry storm**: If 5.6 is down for an extended period, the retry queue grows. The proxy must have configurable bounds and alert when the queue exceeds thresholds.

```java
class DualWriteExecutor {

    CompletableFuture<Data> execute(WriteOperation op, RoutingDecision decision) {
        ClusterClient primary = decision.authority() == LEGACY
            ? legacyClient : modernClient;
        ClusterClient secondary = decision.authority() == LEGACY
            ? modernClient : legacyClient;

        // Primary: synchronous, its result returned to client
        CompletableFuture<Data> primaryResult = primary.executeAsync(op);

        // Secondary: fire-and-confirm
        secondary.executeAsync(op)
            .exceptionally(ex -> {
                retryQueue.enqueue(op, ex);
                metrics.secondaryWriteFailure(op.mapName(), ex);
                return null;
            });

        return primaryResult;
    }
}
```

### 2.7 Listener / Event Proxy

Hazelcast clients register listeners (entry listeners, message listeners, membership listeners) that produce server-push events. The proxy must:

1. **Intercept listener registrations** from the client.
2. **Register equivalent listeners** on the authoritative cluster.
3. **Translate events** from Protocol 2.0 back to Protocol 1.0 format when the authoritative source is the 5.6 cluster (Phase 3+).
4. **Re-register listeners** on phase transitions (e.g., when reads flip from 3.11 to 5.6, entry listeners must be moved).

```
Phase 1-2 (reads from 3.11):
  Client ◄── events ── Proxy ◄── events ── 3.11 cluster

Phase 3+ (reads from 5.6):
  Client ◄── events ── Proxy ◄── events ── 5.6 cluster
                                    ▲
                                    │ (translated from Protocol 2.0
                                    │  event format to 1.0)
```

**Listener migration during phase transition:**

When transitioning from Phase 2 → Phase 3 (read-flip):
1. Register all active listeners on 5.6 cluster.
2. Wait for 5.6 listener registrations to confirm.
3. Atomically swap the event source from 3.11 to 5.6 for each listener.
4. Deregister listeners from 3.11 cluster.

There is a brief window where events from both clusters may arrive. The proxy deduplicates by tracking event sequence numbers per partition.

**Near-Cache Invalidation:**

For clients using near-cache:
- The proxy intercepts `addNearCacheInvalidationListener` requests.
- Registers the equivalent listener on the active cluster.
- Forwards `IMapInvalidation` and `IMapBatchInvalidation` events to the client.
- During dual-write, invalidation events must fire for both cluster writes — the proxy generates synthetic invalidation events for keys written to the secondary cluster if needed.

### 2.8 Migration Engine

Performs bulk data transfer from 3.11 → 5.6 for data that existed before dual-write was enabled.

**Strategy: Partition-by-partition iteration with checkpointing.**

```
┌──────────────────────────────────────────────────────┐
│                  Migration Engine                      │
│                                                        │
│  ┌──────────┐   ┌───────────┐   ┌─────────────────┐  │
│  │ Partition │   │ Key       │   │ Batch Writer    │  │
│  │ Scanner   │──▶│ Filter    │──▶│ (to 5.6)        │  │
│  │ (3.11)    │   │ (skip if  │   │                 │  │
│  │           │   │  already  │   │ putAll() in     │  │
│  │           │   │  written) │   │ chunks of 500   │  │
│  └──────────┘   └───────────┘   └─────────────────┘  │
│                                                        │
│  ┌──────────────────────────────────────────────────┐  │
│  │ Checkpoint Store (partition progress, cursors)    │  │
│  └──────────────────────────────────────────────────┘  │
│                                                        │
│  ┌──────────────────────────────────────────────────┐  │
│  │ Throttle Controller (rate limit to avoid          │  │
│  │ overloading either cluster)                       │  │
│  └──────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────┘
```

**Migration algorithm per map:**

```
for each map M in configured_maps:
    for each partition P in 0..partitionCount-1:
        if checkpoint[M][P] == COMPLETED: continue

        cursor = checkpoint[M][P].cursor or START
        while hasMore:
            batch = legacyClient.scanPartition(M, P, cursor, batchSize=500)
            filteredBatch = filter out keys already in dual-write window
            modernClient.putAll(M, filteredBatch)  // preserves TTL
            checkpoint[M][P] = batch.nextCursor
            throttle.await()

        checkpoint[M][P] = COMPLETED
        metrics.partitionMigrated(M, P)
```

**Key considerations:**

1. **Idempotency**: `putAll` is idempotent for the same key-value pairs. If the proxy crashes mid-migration, restarting from the last checkpoint re-sends some entries but produces the correct final state.

2. **TTL preservation**: When reading entries from 3.11, the remaining TTL must be captured and applied to the 5.6 write. Hazelcast 3.11 provides `getEntryView()` which returns metadata including TTL and creation time. The migration writes to 5.6 with the adjusted remaining TTL.

3. **Avoiding conflicts with live writes**: During migration, live writes are already dual-written (Phase 1/2). The migration uses `putIfAbsent` semantics — if a key was already written via dual-write, the migrated value is skipped (the dual-written value is newer).

4. **Throttling**: The migration must be rate-limited to avoid overwhelming either cluster. Configurable parameters: entries-per-second, concurrent-partitions, batch-size.

5. **Map-level control**: Operators can choose which maps to migrate, in what order, and can pause/resume migration per map.

### 2.9 Validation Engine

Validates data consistency between clusters before and after read-flip.

**Validation strategies:**

| Strategy | Method | When |
|----------|--------|------|
| Key count | Compare `IMap.size()` on both clusters | Post-migration, continuous |
| Sampling | Read random keys from both clusters, compare values | Post-migration, continuous |
| Full scan | Iterate all keys, compare hash of values | Pre-read-flip gate |
| Write echo | For each dual-write, verify read-back from 5.6 matches | Phase 1-2, sampled |

```java
class ValidationEngine {

    ValidationReport validateMap(String mapName) {
        // 1. Key count comparison
        int legacySize = legacyClient.mapSize(mapName);
        int modernSize = modernClient.mapSize(mapName);

        // 2. Random sampling (configurable sample rate)
        Set<Data> sampleKeys = legacyClient.mapKeySet(mapName).sample(sampleRate);
        int mismatches = 0;
        for (Data key : sampleKeys) {
            Data legacyVal = legacyClient.mapGet(mapName, key);
            Data modernVal = modernClient.mapGet(mapName, key);
            if (!Arrays.equals(legacyVal.toBytes(), modernVal.toBytes())) {
                mismatches++;
                mismatchLog.record(mapName, key, legacyVal, modernVal);
            }
        }

        return new ValidationReport(mapName, legacySize, modernSize,
            sampleKeys.size(), mismatches);
    }
}
```

**Continuous validation during Phase 3 (read-flip):**

While reads are served from 5.6, the validator shadows a configurable percentage of reads by also reading from 3.11 and comparing:

```
Client ──read──▶ Proxy ──read──▶ 5.6 (primary, response returned to client)
                   │
                   └──shadow read──▶ 3.11 (compare only, logged if mismatch)
```

This provides real-time confidence that the 5.6 cluster is serving correct data.

### 2.10 Admin API

REST API for operators to control the proxy.

**Endpoints:**

```
POST   /api/v1/phase/advance          Advance to next phase (with safety checks)
POST   /api/v1/phase/rollback         Roll back to previous phase
GET    /api/v1/phase                   Current phase and health status
GET    /api/v1/phase/gates             Check if gates for next phase are met

GET    /api/v1/migration/status        Overall migration progress
GET    /api/v1/migration/maps          Per-map migration status
POST   /api/v1/migration/pause         Pause migration
POST   /api/v1/migration/resume        Resume migration
POST   /api/v1/migration/throttle      Adjust migration rate

GET    /api/v1/validation/report       Latest validation report
POST   /api/v1/validation/run          Trigger immediate validation
GET    /api/v1/validation/mismatches   List of detected mismatches

GET    /api/v1/metrics                 Prometheus-compatible metrics
GET    /api/v1/health                  Health check (both clusters)
GET    /api/v1/connections             Active client connections

GET    /api/v1/retry-queue/depth       Secondary write retry queue depth
POST   /api/v1/retry-queue/drain       Force drain retry queue

GET    /api/v1/clusters/legacy/status  3.11 cluster health
GET    /api/v1/clusters/modern/status  5.6 cluster health
```

**Phase transition safety checks (gates):**

```json
{
  "currentPhase": "MIGRATION",
  "nextPhase": "READ_FLIP",
  "gates": {
    "migration_complete": { "met": true, "detail": "47/47 maps migrated" },
    "validation_passed": { "met": true, "detail": "0 mismatches in 1.2M sampled keys" },
    "retry_queue_empty": { "met": true, "detail": "0 pending retries" },
    "modern_cluster_healthy": { "met": true, "detail": "5/5 members UP" },
    "min_dual_write_duration": { "met": true, "detail": "72h elapsed (min: 24h)" }
  },
  "ready": true
}
```

---

## 3. Data Flow Detail

### 3.1 Map.put — Full Path (Phase 1, Dual-Write)

```
1.  Client sends Protocol 1.0 message:
    Header: frameSize=78, version=1, flags=0xC0, type=0x0101,
            correlationId=42, partitionId=137, dataOffset=18
    Payload: [mapName="orders"][key=Data(...)][value=Data(...)][ttl=60000]

2.  Proxy Protocol 1.0 Codec parses the message:
    → ParsedOperation { service=MAP, method=PUT, mapName="orders",
                         key=<binary>, value=<binary>, ttl=60000,
                         partitionId=137, correlationId=42 }

3.  Routing Engine evaluates (phase=DUAL_WRITE, type=WRITE):
    → RoutingDecision { target=BOTH, authority=LEGACY }

4.  Dual-Write Executor:
    a) Primary (3.11): legacyClient.mapPut("orders", key, value, 60, SECONDS)
       → Returns oldValue (or null)    ← this is the client response
    b) Secondary (5.6): modernClient.mapPut("orders", key, value, 60, SECONDS)
       → Result logged, not returned to client

5.  Proxy Protocol 1.0 Codec encodes response:
    Header: frameSize=N, version=1, flags=0xC0, type=0x0101,
            correlationId=42, partitionId=137, dataOffset=18
    Payload: [oldValue=Data(...) or null]

6.  Response sent to client.
```

### 3.2 Map.get — Full Path (Phase 3, Read-Flip)

```
1.  Client sends Map.get (Protocol 1.0, type=0x0102)

2.  Proxy decodes → ParsedOperation { service=MAP, method=GET, ... }

3.  Routing Engine (phase=READ_FLIP, type=READ):
    → RoutingDecision { target=MODERN_ONLY, authority=MODERN }

4.  modernClient.mapGet("orders", key)
    → Returns value Data blob

5.  Proxy encodes response in Protocol 1.0 format, sends to client.

6.  (Optional, if shadow-validation enabled):
    Background: legacyClient.mapGet("orders", key)
    Compare with modern result, log any mismatch.
```

---

## 4. Serialization Bridge

### 4.1 The Problem

Hazelcast 3.11 clients serialize data using Portable, IdentifiedDataSerializable, or Java Serialization. These produce `Data` blobs. The proxy passes these blobs **opaquely** — it never needs to deserialize them.

However, the 5.6 cluster must be able to deserialize these blobs (for queries, indexing, entry processors, etc.). This requires:

### 4.2 5.6 Cluster Configuration Requirements

```yaml
# hazelcast.yaml for 5.6 cluster
hazelcast:
  serialization:
    # Register same Portable factories as 3.11 cluster
    portable-factories:
      - factory-id: 1
        class-name: com.example.PortableFactoryImpl

    # Register same DataSerializable factories
    data-serializable-factories:
      - factory-id: 1
        class-name: com.example.DataSerializableFactoryImpl

    # If 3.11 uses Java Serialization (not recommended)
    java-serialization-filter:
      whitelist:
        classes:
          - com.example.*
      defaults-disabled: false

    # Match 3.11 portable version
    portable-version: 0
```

### 4.3 Data Blob Pass-Through Architecture

```
3.x Client                                     5.6 Cluster
    │                                               │
    │  Data blob:                                   │
    │  ┌──────────┬──────────┬─────────┐            │
    │  │PartHash  │TypeID=-1 │ Portable│            │
    │  │ (4 bytes)│ (4 bytes)│ payload │            │
    │  └──────────┴──────────┴─────────┘            │
    │                                               │
    │──────► Proxy passes blob unchanged ──────────▶│
    │                                               │
    │        Proxy NEVER deserializes.              │
    │        Same bytes in, same bytes out.         │
```

This is why the proxy does not need to know or care about application classes. The `Data` binary format is stable across Hazelcast versions.

---

## 5. Fault Tolerance & Edge Cases

### 5.1 Proxy Crash Recovery

- The proxy is **stateless** for reads — restarting loses no data.
- For writes, the retry queue (secondary writes that failed) must be persistent. Use an embedded WAL (Write-Ahead Log) backed by local disk or an embedded store (RocksDB/LevelDB).
- Migration checkpoints are persisted to disk. On restart, migration resumes from the last checkpoint.
- Client connections are lost on proxy restart. Hazelcast 3.x clients automatically reconnect.

### 5.2 Proxy High Availability

For production use, run multiple proxy instances behind a TCP load balancer.

```
                    ┌──────────────────┐
                    │  TCP Load        │
3.x Clients ──────▶│  Balancer        │
                    │  (L4, e.g.      │
                    │   HAProxy/NLB)  │
                    └──┬───────────┬──┘
                       │           │
                ┌──────▼──┐  ┌────▼─────┐
                │ Proxy 1 │  │ Proxy 2  │
                └──┬───┬──┘  └──┬───┬───┘
                   │   │        │   │
              ┌────▼┐ ┌▼────┐┌──▼┐ ┌▼────┐
              │3.11 │ │ 5.6 ││3.11│ │ 5.6 │
              │Clust│ │Clust││Clust│ │Clust│
              └─────┘ └─────┘└────┘ └─────┘
```

**Coordination requirements:**
- Phase state must be shared (e.g., stored in a coordination service like ZooKeeper, or in the 5.6 cluster itself as an IMap).
- Migration work must be partitioned across proxy instances to avoid duplicate effort. Each proxy claims partitions via a lease.
- Retry queues are per-instance — each proxy is responsible for its own failed secondary writes.

### 5.3 3.11 Cluster Unavailable During Dual-Write

**During Phases 1-2 (3.11 is authoritative):**
- If 3.11 is down, client writes fail (correct behavior — authoritative source is unavailable).
- Reads fail as well.
- The proxy returns appropriate error responses to the client.

**During Phase 3 (5.6 is authoritative):**
- If 3.11 is down, reads succeed (served from 5.6).
- Writes succeed on 5.6 (authoritative). The 3.11 secondary write fails and is queued for retry.
- This is a key benefit of Phase 3: the legacy cluster is no longer in the critical path.

### 5.4 5.6 Cluster Unavailable During Dual-Write

**During Phases 1-2:**
- Reads succeed (served from 3.11).
- Primary writes to 3.11 succeed. Secondary writes to 5.6 fail and are queued.
- The retry queue absorbs the failure. Once 5.6 recovers, queued writes are replayed.
- **Alert threshold**: If the retry queue exceeds a configurable depth, alert operators. Extended 5.6 outage may require pausing migration and reverting to Phase 0.

### 5.5 Split-Brain / Network Partition

If the proxy loses connectivity to one cluster but the cluster itself is healthy:
- Retry logic handles transient network issues.
- For sustained partitions, the proxy degrades gracefully based on the current phase's authoritative source.
- The health endpoint reports which clusters are reachable.

### 5.6 Clock Skew and TTL

Entries with TTL may expire at different times on the two clusters due to clock differences. Mitigations:
- Use NTP across all nodes.
- The proxy calculates remaining TTL at migration time: `remainingTTL = originalTTL - (now - creationTime)`.
- Accept that minor TTL drift (seconds) is acceptable for most use cases.

---

## 6. Supported Operations Matrix

### 6.1 Priority Tiers

**Tier 1 — Must Have (covers 90%+ of production use):**

| Service | Operations | Dual-Write | Migration |
|---------|-----------|------------|-----------|
| Client | auth, ping, getPartitions, membershipListener | N/A | N/A |
| Map | get, put, remove, containsKey, size, putAll, getAll, keySet, values, entrySet, clear, addEntryListener, removeEntryListener, putIfAbsent, replace, set, lock, unlock, tryLock, isLocked, evict, loadAll | Yes | Yes |

**Tier 2 — Should Have:**

| Service | Operations | Dual-Write | Migration |
|---------|-----------|------------|-----------|
| Map | addInterceptor, executeOnKey, executeOnKeys, executeOnEntries, aggregate, project, addNearCacheInvalidationListener, addPartitionLostListener | Partial | N/A |
| MultiMap | All CRUD + listeners | Yes | Yes |
| Queue | offer, poll, peek, size, iterator, drain, put, take | Yes | Yes |
| List | All CRUD | Yes | Yes |
| Set | All CRUD | Yes | Yes |
| ReplicatedMap | All CRUD + listeners | Yes | Yes |
| Topic | publish, addMessageListener | Dual-publish | N/A |
| Cache (JCache) | get, put, remove, getAll, putAll, containsKey | Yes | Yes |

**Tier 3 — Nice to Have:**

| Service | Notes |
|---------|-------|
| AtomicLong, AtomicRef | CP subsystem in 5.x, different semantics |
| Lock, Semaphore, CountDownLatch | CP subsystem migration is complex |
| Ringbuffer | Used by reliable topic internally |
| ExecutorService | Task submission across clusters is risky |
| Transactions | Two-phase commit across two clusters is not supported |

**Tier 3 operations that cannot be dual-written:**
- `ExecutorService.submitToMember` — the proxy cannot guarantee the same member exists on both clusters.
- Transactions — the proxy does not implement 2PC across clusters. Transactional operations should be flagged as unsupported during dual-write phases with a clear error message to the client.

### 6.2 Entry Processors (Map.executeOnKey)

Entry processors are server-side code execution. They present a unique challenge:

1. The same EntryProcessor class must be deployed on both 3.11 and 5.6 clusters.
2. The proxy sends the serialized EntryProcessor `Data` blob to both clusters.
3. Both clusters deserialize and execute it independently.
4. The authoritative cluster's result is returned to the client.

**Risk**: If the EntryProcessor has side effects beyond the map entry (e.g., writing to another map, calling external services), those side effects happen twice. Operators must audit their EntryProcessors for this.

---

## 7. Observability

### 7.1 Metrics (Prometheus/OpenTelemetry)

```
# Proxy throughput
hup_operations_total{phase, cluster, service, operation, result}
hup_operation_latency_seconds{phase, cluster, service, operation}

# Dual-write health
hup_dual_write_primary_latency_seconds{cluster}
hup_dual_write_secondary_latency_seconds{cluster}
hup_dual_write_secondary_failures_total{cluster, error_type}
hup_retry_queue_depth{cluster}
hup_retry_queue_oldest_age_seconds{cluster}

# Migration progress
hup_migration_partitions_total{map}
hup_migration_partitions_completed{map}
hup_migration_entries_migrated_total{map}
hup_migration_entries_per_second{map}
hup_migration_errors_total{map, error_type}

# Validation
hup_validation_samples_total{map}
hup_validation_mismatches_total{map}
hup_validation_last_run_timestamp{map}

# Connection health
hup_client_connections_active
hup_legacy_cluster_connections_active
hup_modern_cluster_connections_active
hup_legacy_cluster_members
hup_modern_cluster_members

# Protocol stats
hup_protocol_messages_parsed_total{type}
hup_protocol_parse_errors_total
```

### 7.2 Dashboards

Pre-built Grafana dashboards for:
1. **Migration Overview**: Phase, progress bars per map, ETA, error rates.
2. **Dual-Write Health**: Primary vs secondary latency, failure rate, retry queue depth.
3. **Validation Status**: Mismatch count, sample coverage, confidence level.
4. **Client Connections**: Active clients, operation throughput, latency percentiles.

### 7.3 Alerting Rules

| Alert | Condition | Severity |
|-------|-----------|----------|
| SecondaryWriteFailureRate | >1% failures over 5min | Warning |
| RetryQueueBacklog | >10,000 entries | Warning |
| RetryQueueBacklog | >100,000 entries | Critical |
| ValidationMismatch | Any mismatch detected | Critical |
| ClusterUnreachable | Either cluster down >30s | Critical |
| MigrationStalled | No progress for >1hr | Warning |
| ProxyLatencyHigh | p99 >100ms | Warning |

---

## 8. Technology Choices

### 8.1 Language: Java

The proxy should be written in Java:
- Hazelcast's official client libraries are Java-native.
- The Protocol 1.0 codec can leverage Hazelcast's own `ClientMessage` class from the 3.x source.
- Serialization compatibility requires JVM (Portable, DataSerializable, Java Serialization all depend on the JVM).
- NIO/Netty for high-performance networking.

### 8.2 Networking: Netty

- Netty for the client-facing server (Protocol 1.0 acceptor).
- Hazelcast client libraries handle their own networking internally.
- Netty channel pipeline: `LengthFieldBasedFrameDecoder` → `Protocol1Decoder` → `OperationRouter` → `Protocol1Encoder`.

### 8.3 Build: Gradle or Maven

Standard JVM build tooling. Package as a fat JAR or Docker container.

### 8.4 Configuration

```yaml
# hup-config.yaml
proxy:
  bind-address: 0.0.0.0
  port: 5701
  admin-port: 8080

  # Credentials the proxy accepts from 3.x clients
  authentication:
    group-name: "my-cluster"
    group-password: "my-password"

legacy-cluster:
  addresses:
    - 10.0.1.10:5701
    - 10.0.1.11:5701
    - 10.0.1.12:5701
  group-name: "production"
  group-password: "secret"
  connection-timeout-ms: 5000
  smart-routing: true

modern-cluster:
  cluster-name: "production-v2"
  addresses:
    - 10.0.2.10:5701
    - 10.0.2.11:5701
    - 10.0.2.12:5701
  connection-timeout-ms: 5000

migration:
  enabled: true
  maps:
    - name: "orders"
      priority: 1
    - name: "sessions"
      priority: 2
    - name: "cache-*"         # glob pattern
      priority: 3
  batch-size: 500
  entries-per-second: 10000
  concurrent-partitions: 4
  preserve-ttl: true

validation:
  sample-rate: 0.01           # 1% of reads shadowed
  full-scan-before-flip: true
  mismatch-threshold: 0       # zero tolerance

dual-write:
  retry-queue-max-depth: 1000000
  retry-backoff-initial-ms: 100
  retry-backoff-max-ms: 30000
  retry-persistence: rocksdb
  retry-persistence-path: /var/hup/retry-queue

observability:
  metrics-port: 9090
  metrics-path: /metrics
```

---

## 9. Project Structure

```
hazelcast-upgrade-proxy/
├── hup-core/
│   ├── src/main/java/com/hup/
│   │   ├── HazelcastUpgradeProxy.java          # Main entry point
│   │   ├── config/
│   │   │   └── ProxyConfig.java                # Configuration POJO
│   │   ├── protocol/
│   │   │   ├── v1/
│   │   │   │   ├── Protocol1Decoder.java       # Netty decoder for Protocol 1.0
│   │   │   │   ├── Protocol1Encoder.java       # Netty encoder for Protocol 1.0
│   │   │   │   ├── Protocol1Message.java       # Parsed Protocol 1.0 message
│   │   │   │   ├── MessageTypeRegistry.java    # Maps type IDs to operations
│   │   │   │   └── handlers/
│   │   │   │       ├── AuthenticationHandler.java
│   │   │   │       ├── MapOperationHandler.java
│   │   │   │       ├── QueueOperationHandler.java
│   │   │   │       ├── ListenerHandler.java
│   │   │   │       └── ...
│   │   │   └── OperationClassifier.java        # READ/WRITE/LIFECYCLE classification
│   │   ├── routing/
│   │   │   ├── RoutingEngine.java              # Phase-aware routing logic
│   │   │   ├── RoutingDecision.java
│   │   │   └── MigrationPhase.java             # Phase enum + state machine
│   │   ├── cluster/
│   │   │   ├── LegacyClusterClient.java        # 3.11 client wrapper
│   │   │   ├── ModernClusterClient.java        # 5.6 client wrapper
│   │   │   └── ClusterHealthMonitor.java
│   │   ├── dualwrite/
│   │   │   ├── DualWriteExecutor.java          # Concurrent write logic
│   │   │   ├── RetryQueue.java                 # Persistent retry queue
│   │   │   └── WriteConflictResolver.java
│   │   ├── migration/
│   │   │   ├── MigrationEngine.java            # Bulk data mover
│   │   │   ├── PartitionScanner.java           # Iterates 3.11 partitions
│   │   │   ├── MigrationCheckpoint.java        # Persistent progress tracker
│   │   │   └── ThrottleController.java
│   │   ├── validation/
│   │   │   ├── ValidationEngine.java           # Consistency checker
│   │   │   ├── ShadowReadValidator.java        # Phase 3 read comparison
│   │   │   └── ValidationReport.java
│   │   ├── admin/
│   │   │   ├── AdminApiServer.java             # REST API
│   │   │   ├── PhaseController.java            # Phase state machine
│   │   │   └── GateChecker.java                # Phase transition gates
│   │   └── metrics/
│   │       └── ProxyMetrics.java               # Prometheus metrics
│   └── src/main/resources/
│       └── hup-config-default.yaml
├── hup-tests/
│   ├── src/test/java/com/hup/
│   │   ├── integration/
│   │   │   ├── PassthroughPhaseTest.java
│   │   │   ├── DualWritePhaseTest.java
│   │   │   ├── MigrationPhaseTest.java
│   │   │   ├── ReadFlipPhaseTest.java
│   │   │   └── FullMigrationE2ETest.java
│   │   └── unit/
│   │       ├── Protocol1DecoderTest.java
│   │       ├── RoutingEngineTest.java
│   │       └── DualWriteExecutorTest.java
│   └── docker-compose.yaml                     # 3.11 + 5.6 test clusters
├── docs/
│   ├── runbook.md                              # Operator guide
│   └── protocol-1.0-reference.md
├── build.gradle
└── Dockerfile
```

---

## 10. Deployment & Operations Runbook

### 10.1 Deployment Sequence

```
Step 1: Deploy 5.6 cluster (empty, with matching serialization config)
Step 2: Deploy proxy instance(s) in PASSTHROUGH mode
Step 3: Reconfigure 3.x clients to connect to proxy instead of 3.11 cluster
         (just a connection address change — no code changes)
Step 4: Validate PASSTHROUGH is transparent (all operations work, latency acceptable)
Step 5: Advance to DUAL-WRITE via Admin API
Step 6: Monitor dual-write metrics, verify secondary writes succeeding
Step 7: Advance to MIGRATION
Step 8: Monitor migration progress until 100%
Step 9: Run full validation scan
Step 10: Advance to READ-FLIP
Step 11: Monitor shadow validation for soak period (24-72h recommended)
Step 12: Advance to CUTOVER
Step 13: Decommission 3.11 cluster
Step 14: (Optional) Remove proxy, point clients directly at 5.6
          OR keep proxy for future upgrades
```

### 10.2 Rollback Procedures

| From Phase | Rollback To | Procedure |
|------------|------------|-----------|
| DUAL-WRITE | PASSTHROUGH | `POST /api/v1/phase/rollback` — drops 5.6 connections |
| MIGRATION | DUAL-WRITE | `POST /api/v1/migration/pause` then `POST /api/v1/phase/rollback` |
| READ-FLIP | MIGRATION | `POST /api/v1/phase/rollback` — reads revert to 3.11. Listeners re-registered on 3.11. |
| CUTOVER | READ-FLIP | Only if 3.11 is still running. `POST /api/v1/phase/rollback` — re-enables 3.11 connections and dual-write. |

### 10.3 Client Configuration Change

The only change required on 3.x clients — update the connection address:

```xml
<!-- Before: direct to 3.11 cluster -->
<hazelcast-client>
    <network>
        <cluster-members>
            <address>10.0.1.10:5701</address>
            <address>10.0.1.11:5701</address>
        </cluster-members>
    </network>
    <group>
        <name>production</name>
        <password>secret</password>
    </group>
</hazelcast-client>

<!-- After: connect through proxy -->
<hazelcast-client>
    <network>
        <cluster-members>
            <address>proxy.internal:5701</address>
        </cluster-members>
        <!-- Disable smart routing — proxy is a single endpoint -->
        <smart-routing>false</smart-routing>
    </network>
    <group>
        <name>my-cluster</name>
        <password>my-password</password>
    </group>
</hazelcast-client>
```

**No application code changes required.** The proxy speaks the same protocol, same version, same authentication scheme.

---

## 11. Risk Register

| Risk | Likelihood | Impact | Mitigation |
|------|-----------|--------|------------|
| Protocol 1.0 codec bugs (edge cases in message parsing) | Medium | High | Extensive fuzz testing against real 3.11 traffic recordings |
| Entry processor side effects doubled during dual-write | Medium | High | Audit all deployed EntryProcessors; make them idempotent |
| TTL drift causes stale reads after flip | Low | Medium | NTP enforcement; remaining-TTL recalculation |
| Retry queue overflow during extended 5.6 outage | Low | High | Configurable bounds + alerting; auto-pause dual-write at threshold |
| Data serialized with Java Serialization blocked by 5.6 defaults | High | High | Pre-configure 5.6 allowlists; test with production data samples |
| Client near-cache inconsistency during listener migration | Low | Medium | Force near-cache clear on phase transition; sequence dedup |
| Proxy adds latency on the hot path | Medium | Medium | Benchmark target: <2ms p99 added latency; Netty zero-copy where possible |
| Transaction support gap | High | Medium | Document as unsupported during migration; clients must handle |
| Smart-routing client expects multiple members | Low | Low | Proxy advertises only itself; client falls back to single-connection |

---

## 12. Performance Targets

| Metric | Target |
|--------|--------|
| Added latency (p50) | <500μs |
| Added latency (p99) | <2ms |
| Throughput per proxy instance | 50,000 ops/sec |
| Max concurrent client connections | 1,000 per instance |
| Migration throughput | 10,000-100,000 entries/sec (configurable) |
| Memory overhead | <512MB per proxy instance (excluding OS/JVM) |
| Proxy startup time | <10 seconds |

---

## 13. Testing Strategy

### 13.1 Protocol Conformance

Record real Protocol 1.0 traffic from a 3.11 cluster using `tcpdump`. Replay against the proxy's Protocol 1.0 decoder. Verify every message parses correctly and produces identical responses.

### 13.2 Integration Tests (Docker Compose)

```yaml
# docker-compose.yaml
services:
  hazelcast-3-11:
    image: hazelcast/hazelcast:3.11
    ports: ["5701:5701"]

  hazelcast-5-6:
    image: hazelcast/hazelcast:5.6
    ports: ["5702:5701"]

  proxy:
    build: .
    ports: ["5703:5701", "8080:8080"]
    depends_on:
      - hazelcast-3-11
      - hazelcast-5-6
```

Test scenarios:
1. Full lifecycle: Phase 0 → 1 → 2 → 3 → 4 with data at each stage.
2. Crash recovery: Kill proxy during migration, restart, verify resume.
3. Cluster failure: Kill 5.6 during dual-write, verify retry queue, recover.
4. Rollback: Advance to Phase 3, rollback to Phase 2, verify reads revert.
5. Load test: 10,000 ops/sec sustained through all phases.

### 13.3 Chaos Testing

- Network partitions between proxy and each cluster (using `tc` or Toxiproxy).
- Random proxy restarts during migration.
- 5.6 cluster rolling restart during dual-write.
- Clock skew injection to test TTL handling.
