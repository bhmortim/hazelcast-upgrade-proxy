package com.hup.server;

import com.hup.cluster.ClusterOperations;
import com.hup.config.ProxyConfig;
import com.hup.dualwrite.DualWriteExecutor;
import com.hup.metrics.ProxyMetrics;
import com.hup.protocol.OperationClassifier;
import com.hup.protocol.OperationType;
import com.hup.protocol.ParsedOperation;
import com.hup.protocol.v1.MessageTypes;
import com.hup.protocol.v1.PayloadReader;
import com.hup.protocol.v1.PayloadWriter;
import com.hup.protocol.v1.Protocol1Message;
import com.hup.routing.MigrationPhase;
import com.hup.routing.RoutingDecision;
import com.hup.routing.RoutingDecision.AuthoritativeSource;
import com.hup.routing.RoutingDecision.Target;
import com.hup.routing.RoutingEngine;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Netty inbound handler that processes Hazelcast Protocol 1.0 messages from a single client.
 * <p>
 * Each client connection gets its own handler instance with its own {@link ClientSession}.
 * The handler dispatches lifecycle operations locally and routes map operations through the
 * {@link RoutingEngine} to one or both backend clusters.
 */
public class ClientConnectionHandler extends ChannelInboundHandlerAdapter {

    private static final Logger LOG = LoggerFactory.getLogger(ClientConnectionHandler.class);

    private static final String SERVER_VERSION = "3.11";
    private static final int DEFAULT_PARTITION_COUNT = 271;

    private final ProxyConfig config;
    private final ClusterOperations legacyClient;
    private final ClusterOperations modernClient;
    private final RoutingEngine router;
    private final DualWriteExecutor dualWriter;
    private final ProxyMetrics metrics;

    private ClientSession session;

    public ClientConnectionHandler(ProxyConfig config,
                                   ClusterOperations legacyClient,
                                   ClusterOperations modernClient,
                                   RoutingEngine router,
                                   DualWriteExecutor dualWriter,
                                   ProxyMetrics metrics) {
        this.config = config;
        this.legacyClient = legacyClient;
        this.modernClient = modernClient;
        this.router = router;
        this.dualWriter = dualWriter;
        this.metrics = metrics;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        InetSocketAddress remote = (InetSocketAddress) ctx.channel().remoteAddress();
        session = new ClientSession(remote);
        LOG.info("Client connected from {}", remote);
        super.channelActive(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        LOG.info("Client disconnected: {} (ops={})", session.getRemoteAddress(), session.getOperationCount());
        super.channelInactive(ctx);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (!(msg instanceof Protocol1Message protoMsg)) {
            LOG.warn("Unexpected message type: {}", msg.getClass().getName());
            return;
        }
        try {
            handleMessage(ctx, protoMsg);
        } catch (Exception e) {
            LOG.error("Error handling message {}: {}", protoMsg, e.getMessage(), e);
        } finally {
            // Release the underlying buffer from the decoder
            protoMsg.rawBuffer().release();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        LOG.error("Channel exception from {}: {}", session != null ? session.getRemoteAddress() : "unknown",
                cause.getMessage(), cause);
        ctx.close();
    }

    // ── Message dispatch ────────────────────────────────────────────

    private void handleMessage(ChannelHandlerContext ctx, Protocol1Message msg) {
        int messageType = msg.messageType();
        session.incrementOps();

        String phase = router.getCurrentPhase().name();
        String service = resolveService(messageType);
        String operation = resolveOperation(messageType);
        String cluster = "proxy";

        long startNanos = System.nanoTime();
        String result = "success";
        try {
            switch (messageType) {
                case MessageTypes.CLIENT_AUTHENTICATION -> handleAuthentication(ctx, msg);
                case MessageTypes.CLIENT_GET_PARTITIONS -> handleGetPartitions(ctx, msg);
                case MessageTypes.CLIENT_PING -> handlePing(ctx, msg);
                case MessageTypes.CLIENT_CREATE_PROXY -> handleCreateProxy(ctx, msg);
                case MessageTypes.CLIENT_DESTROY_PROXY -> handleDestroyProxy(ctx, msg);
                case MessageTypes.CLIENT_ADD_MEMBERSHIP_LISTENER -> handleAddMembershipListener(ctx, msg);
                default -> {
                    if (OperationClassifier.isMapOperation(messageType)) {
                        ParsedOperation op = parseMapOperation(msg);
                        RoutingDecision decision = router.route(op.operationType());
                        cluster = resolveCluster(decision);
                        handleMapOperation(ctx, op, decision);
                    } else {
                        LOG.warn("Unsupported message type: 0x{}", Integer.toHexString(messageType));
                        sendVoidResponse(ctx, msg);
                    }
                }
            }
        } catch (Exception e) {
            result = "failure";
            throw e;
        } finally {
            long elapsedNanos = System.nanoTime() - startNanos;
            metrics.recordOperation(phase, cluster, service, operation, result);
            metrics.recordLatency(phase, cluster, service, operation, elapsedNanos);
        }
    }

    // ── Lifecycle handlers ──────────────────────────────────────────

    private void handleAuthentication(ChannelHandlerContext ctx, Protocol1Message msg) {
        PayloadReader reader = new PayloadReader(msg.payload());
        String username = reader.readString();       // group name
        String password = reader.readString();       // group password
        // remaining auth fields: isOwnerConnection(bool), clientType(string), serializationVersion(byte), clientHazelcastVersion(string)

        String expectedGroup = config.getProxy().getAuthentication().getGroupName();
        String expectedPassword = config.getProxy().getAuthentication().getGroupPassword();

        boolean authSuccess = true;
        if (expectedGroup != null && !expectedGroup.equals(username)) {
            authSuccess = false;
        }
        if (expectedPassword != null && !expectedPassword.equals(password)) {
            authSuccess = false;
        }

        String clientUuid = UUID.randomUUID().toString();
        session.setClientUuid(clientUuid);
        session.setClientType("JAVA");
        session.setAuthenticated(authSuccess);

        // Build authentication response payload:
        //   status (byte): 0 = authenticated
        //   address (string host + int port)
        //   uuid (string)
        //   ownerUuid (string)
        //   serializationVersion (byte)
        //   serverHazelcastVersion (string)
        //   partitionCount (int)
        PayloadWriter writer = new PayloadWriter();
        writer.writeByte(authSuccess ? 0 : 1);  // status: 0=OK, 1=CREDENTIALS_FAILED
        writer.writeString(config.getProxy().getBindAddress());
        writer.writeInt(config.getProxy().getPort());
        writer.writeString(clientUuid);
        writer.writeString(clientUuid);  // ownerUuid = same as clientUuid for proxy
        writer.writeByte(1);  // serialization version
        writer.writeString(SERVER_VERSION);
        writer.writeInt(getPartitionCount());

        ByteBuf response = Protocol1Message.buildResponse(
                MessageTypes.CLIENT_AUTHENTICATION,
                msg.correlationId(),
                msg.partitionId(),
                writer.buffer());
        ctx.writeAndFlush(response);

        if (authSuccess) {
            LOG.info("Client {} authenticated as group '{}' from {}",
                    clientUuid, username, session.getRemoteAddress());
        } else {
            LOG.warn("Authentication failed for group '{}' from {}", username, session.getRemoteAddress());
        }
    }

    private void handleGetPartitions(ChannelHandlerContext ctx, Protocol1Message msg) {
        // Return partition table mapping all partitions to the proxy address.
        // Wire format: int count, then for each partition: (address, partitionIds list)
        // We emit one entry: proxy address owns all partitions.
        int partitionCount = getPartitionCount();

        PayloadWriter writer = new PayloadWriter();
        // Number of address entries
        writer.writeInt(1);
        // Address: host (string) + port (int)
        writer.writeString(config.getProxy().getBindAddress());
        writer.writeInt(config.getProxy().getPort());
        // Partition IDs for this address: count + each ID
        writer.writeInt(partitionCount);
        for (int i = 0; i < partitionCount; i++) {
            writer.writeInt(i);
        }

        ByteBuf response = Protocol1Message.buildResponse(
                MessageTypes.CLIENT_GET_PARTITIONS,
                msg.correlationId(),
                msg.partitionId(),
                writer.buffer());
        ctx.writeAndFlush(response);
        LOG.debug("Sent partition table ({} partitions) to {}", partitionCount, session.getRemoteAddress());
    }

    private void handlePing(ChannelHandlerContext ctx, Protocol1Message msg) {
        ByteBuf response = Protocol1Message.buildVoidResponse(
                MessageTypes.CLIENT_PING,
                msg.correlationId(),
                msg.partitionId());
        ctx.writeAndFlush(response);
    }

    private void handleCreateProxy(ChannelHandlerContext ctx, Protocol1Message msg) {
        // No-op: the proxy handles all distributed objects transparently
        sendVoidResponse(ctx, msg);
        LOG.debug("CreateProxy handled (no-op) for {}", session.getRemoteAddress());
    }

    private void handleDestroyProxy(ChannelHandlerContext ctx, Protocol1Message msg) {
        sendVoidResponse(ctx, msg);
        LOG.debug("DestroyProxy handled (no-op) for {}", session.getRemoteAddress());
    }

    private void handleAddMembershipListener(ChannelHandlerContext ctx, Protocol1Message msg) {
        // Return a registration UUID. The proxy acts as the only "member" the client sees.
        String registrationId = UUID.randomUUID().toString();
        session.registerListener(registrationId, "__membership__");

        PayloadWriter writer = new PayloadWriter();
        writer.writeString(registrationId);

        ByteBuf response = Protocol1Message.buildResponse(
                MessageTypes.CLIENT_ADD_MEMBERSHIP_LISTENER,
                msg.correlationId(),
                msg.partitionId(),
                writer.buffer());
        ctx.writeAndFlush(response);
        LOG.debug("Membership listener registered: {} for {}", registrationId, session.getRemoteAddress());
    }

    // ── Map operation parsing ───────────────────────────────────────

    private ParsedOperation parseMapOperation(Protocol1Message msg) {
        int messageType = msg.messageType();
        OperationType opType = OperationClassifier.classify(messageType);
        PayloadReader reader = new PayloadReader(msg.payload());

        String name = null;
        byte[] keyData = null;
        byte[] valueData = null;
        byte[] extraData = null;
        long threadId = 0;
        long ttl = 0;

        switch (messageType) {
            case MessageTypes.MAP_GET -> {
                name = reader.readString();
                keyData = reader.readData();
                threadId = reader.readLong();
            }
            case MessageTypes.MAP_PUT -> {
                name = reader.readString();
                keyData = reader.readData();
                valueData = reader.readData();
                threadId = reader.readLong();
                ttl = reader.readLong();
            }
            case MessageTypes.MAP_REMOVE -> {
                name = reader.readString();
                keyData = reader.readData();
                threadId = reader.readLong();
            }
            case MessageTypes.MAP_SET -> {
                name = reader.readString();
                keyData = reader.readData();
                valueData = reader.readData();
                threadId = reader.readLong();
                ttl = reader.readLong();
            }
            case MessageTypes.MAP_DELETE -> {
                name = reader.readString();
                keyData = reader.readData();
                threadId = reader.readLong();
            }
            case MessageTypes.MAP_CONTAINS_KEY -> {
                name = reader.readString();
                keyData = reader.readData();
                threadId = reader.readLong();
            }
            case MessageTypes.MAP_SIZE -> {
                name = reader.readString();
            }
            case MessageTypes.MAP_IS_EMPTY -> {
                name = reader.readString();
            }
            case MessageTypes.MAP_CLEAR -> {
                name = reader.readString();
            }
            case MessageTypes.MAP_PUT_IF_ABSENT -> {
                name = reader.readString();
                keyData = reader.readData();
                valueData = reader.readData();
                threadId = reader.readLong();
                ttl = reader.readLong();
            }
            case MessageTypes.MAP_REPLACE -> {
                name = reader.readString();
                keyData = reader.readData();
                valueData = reader.readData();
                threadId = reader.readLong();
            }
            case MessageTypes.MAP_REPLACE_IF_SAME -> {
                name = reader.readString();
                keyData = reader.readData();
                extraData = reader.readData();  // testValue (old value)
                valueData = reader.readData();  // newValue
                threadId = reader.readLong();
            }
            case MessageTypes.MAP_REMOVE_IF_SAME -> {
                name = reader.readString();
                keyData = reader.readData();
                valueData = reader.readData();
                threadId = reader.readLong();
            }
            case MessageTypes.MAP_GET_ALL -> {
                name = reader.readString();
                // Keys are read as a list: int count then Data[]
                // Store raw payload for bulk handling; keyData is not used
            }
            case MessageTypes.MAP_PUT_ALL -> {
                name = reader.readString();
                // Entries are read as pairs: int count then key/value pairs
            }
            case MessageTypes.MAP_KEY_SET -> {
                name = reader.readString();
            }
            case MessageTypes.MAP_VALUES -> {
                name = reader.readString();
            }
            case MessageTypes.MAP_ENTRY_SET -> {
                name = reader.readString();
            }
            default -> {
                // Fallback: try to read at least the map name
                if (msg.payload().readableBytes() > 0) {
                    name = reader.readString();
                }
            }
        }

        return new ParsedOperation(
                messageType, msg.correlationId(), msg.partitionId(),
                opType, name, keyData, valueData, extraData, threadId, ttl,
                msg.payload());
    }

    // ── Map operation execution ─────────────────────────────────────

    private void handleMapOperation(ChannelHandlerContext ctx, ParsedOperation op, RoutingDecision decision) {

        if (decision.target() == Target.PROXY_HANDLED) {
            // Should not happen for map operations, but handle gracefully
            LOG.warn("Unexpected PROXY_HANDLED routing for map op: 0x{}", Integer.toHexString(op.messageType()));
            sendVoidResponse(ctx, op);
            return;
        }

        try {
            switch (op.messageType()) {
                // ── Data-returning operations (nullable byte[] response) ────
                case MessageTypes.MAP_GET -> {
                    byte[] result = executeOnTarget(decision, op, (client) ->
                            client.mapGet(op.name(), op.keyData()));
                    sendDataResponse(ctx, op, result);
                }
                case MessageTypes.MAP_PUT -> {
                    byte[] result = dualWriter.executeMapOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), op.valueData(), op.extraData(), op.ttl());
                    sendDataResponse(ctx, op, result);
                }
                case MessageTypes.MAP_REMOVE -> {
                    byte[] result = dualWriter.executeMapOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), op.valueData(), op.extraData(), op.ttl());
                    sendDataResponse(ctx, op, result);
                }
                case MessageTypes.MAP_PUT_IF_ABSENT -> {
                    byte[] result = dualWriter.executeMapOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), op.valueData(), op.extraData(), op.ttl());
                    sendDataResponse(ctx, op, result);
                }
                case MessageTypes.MAP_REPLACE -> {
                    byte[] result = dualWriter.executeMapOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), op.valueData(), op.extraData(), op.ttl());
                    sendDataResponse(ctx, op, result);
                }

                // ── Boolean-returning operations ────────────────────────────
                case MessageTypes.MAP_CONTAINS_KEY -> {
                    boolean result = executeBooleanOnTarget(decision, op, (client) ->
                            client.mapContainsKey(op.name(), op.keyData()));
                    sendBooleanResponse(ctx, op, result);
                }
                case MessageTypes.MAP_IS_EMPTY -> {
                    boolean result = executeBooleanOnTarget(decision, op, (client) ->
                            client.mapIsEmpty(op.name()));
                    sendBooleanResponse(ctx, op, result);
                }
                case MessageTypes.MAP_REPLACE_IF_SAME -> {
                    boolean result = dualWriter.executeBooleanOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), op.valueData(), op.extraData(), op.ttl());
                    sendBooleanResponse(ctx, op, result);
                }
                case MessageTypes.MAP_REMOVE_IF_SAME -> {
                    boolean result = dualWriter.executeBooleanOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), op.valueData(), op.extraData(), op.ttl());
                    sendBooleanResponse(ctx, op, result);
                }

                // ── Int-returning operations ────────────────────────────────
                case MessageTypes.MAP_SIZE -> {
                    int result = executeIntOnTarget(decision, op, (client) ->
                            client.mapSize(op.name()));
                    sendIntResponse(ctx, op, result);
                }

                // ── Void operations ─────────────────────────────────────────
                case MessageTypes.MAP_SET -> {
                    dualWriter.executeVoidOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), op.valueData(), op.extraData(), op.ttl());
                    sendVoidResponse(ctx, op);
                }
                case MessageTypes.MAP_DELETE -> {
                    dualWriter.executeVoidOperation(
                            decision, op.name(), op.messageType(),
                            op.keyData(), null, null, 0);
                    sendVoidResponse(ctx, op);
                }
                case MessageTypes.MAP_CLEAR -> {
                    dualWriter.executeVoidOperation(
                            decision, op.name(), op.messageType(),
                            null, null, null, 0);
                    sendVoidResponse(ctx, op);
                }

                // ── Collection operations ───────────────────────────────────
                case MessageTypes.MAP_KEY_SET -> {
                    Set<byte[]> keys = executeOnTarget(decision, op, (client) ->
                            client.mapKeySet(op.name()));
                    sendDataListResponse(ctx, op, keys);
                }
                case MessageTypes.MAP_VALUES -> {
                    Collection<byte[]> values = executeOnTarget(decision, op, (client) ->
                            client.mapValues(op.name()));
                    sendDataListResponse(ctx, op, values);
                }
                case MessageTypes.MAP_ENTRY_SET -> {
                    Set<Map.Entry<byte[], byte[]>> entries = executeOnTarget(decision, op, (client) ->
                            client.mapEntrySet(op.name()));
                    sendEntryListResponse(ctx, op, entries);
                }
                case MessageTypes.MAP_GET_ALL -> {
                    // Re-parse the keys list from the raw payload
                    PayloadReader reader = new PayloadReader(op.rawPayload().duplicate());
                    reader.readString(); // skip map name (already parsed)
                    int keyCount = reader.readInt();
                    Set<byte[]> keys = new HashSet<>(keyCount);
                    for (int i = 0; i < keyCount; i++) {
                        keys.add(reader.readData());
                    }
                    Map<byte[], byte[]> result = executeOnTarget(decision, op, (client) ->
                            client.mapGetAll(op.name(), keys));
                    sendEntryListResponse(ctx, op, result.entrySet());
                }
                case MessageTypes.MAP_PUT_ALL -> {
                    // Re-parse entries from the raw payload
                    PayloadReader reader = new PayloadReader(op.rawPayload().duplicate());
                    reader.readString(); // skip map name
                    int entryCount = reader.readInt();
                    Map<byte[], byte[]> entries = new LinkedHashMap<>(entryCount);
                    for (int i = 0; i < entryCount; i++) {
                        byte[] key = reader.readData();
                        byte[] value = reader.readData();
                        entries.put(key, value);
                    }
                    // Execute putAll on the target(s)
                    ClusterOperations primary = pickClient(decision.authority());
                    primary.mapPutAll(op.name(), entries);
                    if (decision.target() == Target.BOTH) {
                        ClusterOperations secondary = pickSecondaryClient(decision.authority());
                        String secondaryName = decision.authority() == AuthoritativeSource.LEGACY ? "modern" : "legacy";
                        try {
                            secondary.mapPutAll(op.name(), entries);
                        } catch (Exception e) {
                            LOG.warn("Secondary putAll failed for map {}: {}", op.name(), e.getMessage());
                            metrics.recordSecondaryWriteFailure(secondaryName, "exception");
                        }
                    }
                    sendVoidResponse(ctx, op);
                }

                default -> {
                    LOG.warn("Unhandled map operation: 0x{}", Integer.toHexString(op.messageType()));
                    sendVoidResponse(ctx, op);
                }
            }
        } catch (Exception e) {
            LOG.error("Error executing map operation 0x{} on map '{}': {}",
                    Integer.toHexString(op.messageType()), op.name(), e.getMessage(), e);
            // Send an error response -- for protocol 1.0, a void response signals no data
            sendVoidResponse(ctx, op);
        }
    }

    // ── Target selection helpers ─────────────────────────────────────

    private ClusterOperations pickClient(AuthoritativeSource authority) {
        return switch (authority) {
            case LEGACY -> legacyClient;
            case MODERN -> modernClient;
            case PROXY -> legacyClient; // fallback; should not happen for data ops
        };
    }

    private ClusterOperations pickSecondaryClient(AuthoritativeSource authority) {
        return switch (authority) {
            case LEGACY -> modernClient;
            case MODERN -> legacyClient;
            case PROXY -> modernClient;
        };
    }

    private ClusterOperations pickClientForTarget(RoutingDecision decision) {
        return switch (decision.target()) {
            case LEGACY_ONLY -> legacyClient;
            case MODERN_ONLY -> modernClient;
            case BOTH -> pickClient(decision.authority());
            case PROXY_HANDLED -> legacyClient; // fallback
        };
    }

    @FunctionalInterface
    private interface ClusterFunction<T> {
        T apply(ClusterOperations client);
    }

    /**
     * Execute a read operation on the authoritative target cluster.
     */
    private <T> T executeOnTarget(RoutingDecision decision, ParsedOperation op, ClusterFunction<T> fn) {
        ClusterOperations client = pickClientForTarget(decision);
        return fn.apply(client);
    }

    private boolean executeBooleanOnTarget(RoutingDecision decision, ParsedOperation op, ClusterFunction<Boolean> fn) {
        ClusterOperations client = pickClientForTarget(decision);
        return fn.apply(client);
    }

    private int executeIntOnTarget(RoutingDecision decision, ParsedOperation op, ClusterFunction<Integer> fn) {
        ClusterOperations client = pickClientForTarget(decision);
        return fn.apply(client);
    }

    // ── Response builders ───────────────────────────────────────────

    private void sendDataResponse(ChannelHandlerContext ctx, ParsedOperation op, byte[] data) {
        PayloadWriter writer = new PayloadWriter();
        writer.writeData(data);  // writes -1 for null
        ByteBuf response = Protocol1Message.buildResponse(
                op.messageType(), op.correlationId(), op.partitionId(), writer.buffer());
        ctx.writeAndFlush(response);
    }

    private void sendBooleanResponse(ChannelHandlerContext ctx, ParsedOperation op, boolean value) {
        PayloadWriter writer = new PayloadWriter();
        writer.writeBoolean(value);
        ByteBuf response = Protocol1Message.buildResponse(
                op.messageType(), op.correlationId(), op.partitionId(), writer.buffer());
        ctx.writeAndFlush(response);
    }

    private void sendIntResponse(ChannelHandlerContext ctx, ParsedOperation op, int value) {
        PayloadWriter writer = new PayloadWriter();
        writer.writeInt(value);
        ByteBuf response = Protocol1Message.buildResponse(
                op.messageType(), op.correlationId(), op.partitionId(), writer.buffer());
        ctx.writeAndFlush(response);
    }

    private void sendVoidResponse(ChannelHandlerContext ctx, ParsedOperation op) {
        ByteBuf response = Protocol1Message.buildVoidResponse(
                op.messageType(), op.correlationId(), op.partitionId());
        ctx.writeAndFlush(response);
    }

    private void sendVoidResponse(ChannelHandlerContext ctx, Protocol1Message msg) {
        ByteBuf response = Protocol1Message.buildVoidResponse(
                msg.messageType(), msg.correlationId(), msg.partitionId());
        ctx.writeAndFlush(response);
    }

    private void sendDataListResponse(ChannelHandlerContext ctx, ParsedOperation op, Collection<byte[]> items) {
        PayloadWriter writer = new PayloadWriter();
        List<byte[]> list = (items instanceof List) ? (List<byte[]>) items : new ArrayList<>(items);
        writer.writeDataList(list);
        ByteBuf response = Protocol1Message.buildResponse(
                op.messageType(), op.correlationId(), op.partitionId(), writer.buffer());
        ctx.writeAndFlush(response);
    }

    private void sendEntryListResponse(ChannelHandlerContext ctx, ParsedOperation op,
                                       Collection<Map.Entry<byte[], byte[]>> entries) {
        PayloadWriter writer = new PayloadWriter();
        writer.writeEntryList(entries);
        ByteBuf response = Protocol1Message.buildResponse(
                op.messageType(), op.correlationId(), op.partitionId(), writer.buffer());
        ctx.writeAndFlush(response);
    }

    // ── Utility ─────────────────────────────────────────────────────

    private int getPartitionCount() {
        try {
            if (legacyClient.isConnected()) {
                return legacyClient.getPartitionCount();
            }
        } catch (Exception e) {
            LOG.debug("Could not get partition count from legacy client: {}", e.getMessage());
        }
        return DEFAULT_PARTITION_COUNT;
    }

    // ── Metrics helpers ─────────────────────────────────────────────

    private static String resolveService(int messageType) {
        int serviceId = MessageTypes.serviceId(messageType);
        return switch (serviceId) {
            case 0x00 -> "client";
            case 0x01 -> "map";
            default -> "service_0x" + Integer.toHexString(serviceId);
        };
    }

    private static String resolveOperation(int messageType) {
        return switch (messageType) {
            case MessageTypes.CLIENT_AUTHENTICATION -> "auth";
            case MessageTypes.CLIENT_GET_PARTITIONS -> "getPartitions";
            case MessageTypes.CLIENT_PING -> "ping";
            case MessageTypes.CLIENT_CREATE_PROXY -> "createProxy";
            case MessageTypes.CLIENT_DESTROY_PROXY -> "destroyProxy";
            case MessageTypes.CLIENT_ADD_MEMBERSHIP_LISTENER -> "addMembershipListener";
            case MessageTypes.MAP_GET -> "get";
            case MessageTypes.MAP_PUT -> "put";
            case MessageTypes.MAP_REMOVE -> "remove";
            case MessageTypes.MAP_SET -> "set";
            case MessageTypes.MAP_DELETE -> "delete";
            case MessageTypes.MAP_CONTAINS_KEY -> "containsKey";
            case MessageTypes.MAP_SIZE -> "size";
            case MessageTypes.MAP_IS_EMPTY -> "isEmpty";
            case MessageTypes.MAP_CLEAR -> "clear";
            case MessageTypes.MAP_PUT_IF_ABSENT -> "putIfAbsent";
            case MessageTypes.MAP_REPLACE -> "replace";
            case MessageTypes.MAP_REPLACE_IF_SAME -> "replaceIfSame";
            case MessageTypes.MAP_REMOVE_IF_SAME -> "removeIfSame";
            case MessageTypes.MAP_GET_ALL -> "getAll";
            case MessageTypes.MAP_PUT_ALL -> "putAll";
            case MessageTypes.MAP_KEY_SET -> "keySet";
            case MessageTypes.MAP_VALUES -> "values";
            case MessageTypes.MAP_ENTRY_SET -> "entrySet";
            default -> "op_0x" + Integer.toHexString(messageType);
        };
    }

    private static String resolveCluster(RoutingDecision decision) {
        return switch (decision.target()) {
            case LEGACY_ONLY -> "legacy";
            case MODERN_ONLY -> "modern";
            case BOTH -> "both";
            case PROXY_HANDLED -> "proxy";
        };
    }
}
