# Operator Runbook — Hazelcast Upgrade Proxy

This document provides step-by-step instructions for running a production migration from Hazelcast 3.11 to 5.x using the Hazelcast Upgrade Proxy (HUP).

## Pre-Migration Checklist

- [ ] 5.x cluster deployed and healthy (empty, no data)
- [ ] 5.x cluster has matching serialization config (Portable factories, DataSerializable factories, Java Serialization allowlists if applicable)
- [ ] Proxy configuration YAML prepared with correct addresses and credentials
- [ ] Prometheus/Grafana monitoring configured to scrape proxy metrics
- [ ] Alerting rules deployed (see [Alerting](#alerting) section)
- [ ] Migration maps identified and prioritized in config
- [ ] EntryProcessors audited for idempotency (if using `executeOnKey`)
- [ ] Rollback plan reviewed and understood by all operators
- [ ] Maintenance window communicated (even though migration is zero-downtime, stakeholders should be aware)

## Step-by-Step Migration

### Step 1: Deploy the Proxy (PASSTHROUGH)

```bash
# Start the proxy
java -jar hup-core.jar /etc/hup/config.yaml

# Verify it starts in PASSTHROUGH phase
curl http://proxy:8080/api/v1/phase
# → {"phase":"PASSTHROUGH"}

# Verify health
curl http://proxy:8080/api/v1/health
```

### Step 2: Redirect Clients to the Proxy

Update client configurations to point at the proxy address instead of the 3.11 cluster directly. Set `smart-routing` to `false`.

```xml
<network>
    <cluster-members>
        <address>proxy.internal:5701</address>
    </cluster-members>
    <smart-routing>false</smart-routing>
</network>
```

Rolling restart your application instances. Monitor:
- `hup_operations_total` — operations flowing through the proxy
- `hup_active_client_connections` — clients connected
- `hup_operation_latency` — added latency should be <2ms p99

**Validation**: Run your application's smoke tests. All functionality should work identically.

**Soak time**: Run in PASSTHROUGH for at least 1-2 hours to verify stability.

### Step 3: Advance to DUAL_WRITE

```bash
# Check gates
curl http://proxy:8080/api/v1/phase/gates
# Verify all gates are "met": true

# Advance
curl -X POST http://proxy:8080/api/v1/phase/advance
# → {"phase":"DUAL_WRITE","previousPhase":"PASSTHROUGH"}
```

Monitor:
- `hup_secondary_write_failures_total` — should be zero or very low
- `hup_retry_queue_depth` — should stay near zero
- `hup_operation_latency` — slight increase expected due to dual-write

**Validation**: Check that data is appearing in the 5.x cluster. Use Hazelcast Management Center or a direct 5.x client to verify.

**Soak time**: Run in DUAL_WRITE for at least 4-8 hours.

**Rollback**: If issues arise:
```bash
curl -X POST http://proxy:8080/api/v1/phase/rollback
# → {"phase":"PASSTHROUGH","previousPhase":"DUAL_WRITE"}
```

### Step 4: Advance to MIGRATION

```bash
curl -X POST http://proxy:8080/api/v1/phase/advance
# → {"phase":"MIGRATION","previousPhase":"DUAL_WRITE"}
```

The migration engine starts automatically. Monitor progress:

```bash
# Check migration status
curl http://proxy:8080/api/v1/migration/status
# → {"running":true,"paused":false,"maps":{"orders":{"totalPartitions":271,"completedPartitions":42,...}}}

# If the migration is overwhelming the clusters, throttle it
curl -X POST http://proxy:8080/api/v1/migration/pause
# ... adjust config or wait for cluster to recover ...
curl -X POST http://proxy:8080/api/v1/migration/resume
```

Monitor:
- `hup_migration_completed_partitions` / `hup_migration_total_partitions` — per-map progress
- Cluster CPU/memory on both clusters
- `hup_retry_queue_depth` — should not grow during migration

**Wait** until migration reports 100% for all maps.

### Step 5: Validate Data Consistency

```bash
# Run a full validation
curl -X POST http://proxy:8080/api/v1/validation/run
# → {"reports":[{"mapName":"orders","legacyKeyCount":1500000,"modernKeyCount":1500000,"sampleSize":15000,"mismatches":0,...}],"allPassing":true}
```

All reports should show:
- `legacyKeyCount` == `modernKeyCount`
- `mismatches` == 0
- `isPassing` == true

If mismatches are found, investigate before proceeding. Check:
- Are there keys with TTLs that expired on one cluster but not the other?
- Were there failed secondary writes that haven't been retried yet?

### Step 6: Advance to READ_FLIP

```bash
# Check gates
curl http://proxy:8080/api/v1/phase/gates
# All gates should be met

curl -X POST http://proxy:8080/api/v1/phase/advance
# → {"phase":"READ_FLIP","previousPhase":"MIGRATION"}
```

Reads are now served from the 5.x cluster. Writes still go to both.

Monitor:
- `hup_validation_samples_total{match="true"}` — shadow validation results
- `hup_validation_samples_total{match="false"}` — should be zero
- Application behavior — verify your application works correctly
- Response latencies — may change as reads now come from 5.x

**Soak time**: Run in READ_FLIP for at least 24-72 hours.

**Rollback**: If issues arise:
```bash
curl -X POST http://proxy:8080/api/v1/phase/rollback
# → {"phase":"MIGRATION","previousPhase":"READ_FLIP"}
# Reads immediately revert to 3.11
```

### Step 7: Advance to CUTOVER

```bash
curl -X POST http://proxy:8080/api/v1/phase/advance
# → {"phase":"CUTOVER","previousPhase":"READ_FLIP"}
```

The 3.11 cluster is now disconnected. All traffic goes to 5.x only.

### Step 8: Decommission

1. Shut down the 3.11 cluster
2. (Optional) Remove the proxy — point clients directly at 5.x and upgrade client libraries
3. (Optional) Keep the proxy running for monitoring/metrics during the transition period

## Rollback Procedures

| From Phase | Rollback To | Command | Notes |
|------------|------------|---------|-------|
| DUAL_WRITE | PASSTHROUGH | `POST /api/v1/phase/rollback` | Drops 5.x connections |
| MIGRATION | DUAL_WRITE | `POST /api/v1/migration/pause` then `POST /api/v1/phase/rollback` | Pauses migration first |
| READ_FLIP | MIGRATION | `POST /api/v1/phase/rollback` | Reads revert to 3.11 immediately |
| CUTOVER | READ_FLIP | `POST /api/v1/phase/rollback` | Only if 3.11 is still running |

## Alerting

### Recommended Alert Rules

| Alert | Condition | Severity |
|-------|-----------|----------|
| SecondaryWriteFailureRate | `rate(hup_secondary_write_failures_total[5m]) > 0.01` | Warning |
| RetryQueueBacklog | `hup_retry_queue_depth > 10000` | Warning |
| RetryQueueCritical | `hup_retry_queue_depth > 100000` | Critical |
| ValidationMismatch | `hup_validation_samples_total{match="false"} > 0` | Critical |
| ProxyLatencyHigh | `histogram_quantile(0.99, hup_operation_latency) > 0.1` | Warning |
| MigrationStalled | Migration progress unchanged for >1hr | Warning |

## Troubleshooting

### Client can't connect to proxy

- Verify the proxy is listening: `curl http://proxy:8080/api/v1/health`
- Check client config: `smart-routing` must be `false`
- Check group name/password match the proxy config's `proxy.authentication` section

### High retry queue depth

- Check 5.x cluster health — it may be overloaded or unreachable
- Pause migration if running: `POST /api/v1/migration/pause`
- Check `hup_secondary_write_failures_total` for error patterns
- Consider rolling back to PASSTHROUGH if the 5.x cluster is down

### Validation mismatches

- Check for TTL-related drift (keys expired on one cluster but not the other)
- Verify serialization config matches between clusters
- Check if there are pending entries in the retry queue
- Re-run validation after retry queue is drained

### Migration is slow

- Increase `migration.entriesPerSecond` in config (requires restart)
- Increase `migration.concurrentPartitions`
- Check cluster CPU/memory — migration may be throttled by cluster capacity
- Check network bandwidth between proxy and clusters

### Proxy restart during migration

- Migration checkpoints are persisted to disk
- On restart, migration resumes from the last checkpoint
- No data loss — entries may be re-sent (putAll is idempotent for same key-value pairs)
