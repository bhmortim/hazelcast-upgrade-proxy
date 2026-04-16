package com.hup.server;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-client-connection state tracking.
 * <p>
 * Created when a client TCP connection is accepted and held for the lifetime
 * of that connection. Thread-safe for concurrent access from Netty I/O threads.
 */
public class ClientSession {

    private volatile String clientUuid;
    private volatile String clientType;
    private volatile boolean authenticated;
    private final InetSocketAddress remoteAddress;
    private final Map<String, String> activeListeners = new ConcurrentHashMap<>();
    private final long connectedAt;
    private final AtomicLong operationCount = new AtomicLong();

    public ClientSession(InetSocketAddress remoteAddress) {
        this.remoteAddress = remoteAddress;
        this.connectedAt = System.currentTimeMillis();
    }

    // ── Getters ─────────────────────────────────────────────────────

    public String getClientUuid() {
        return clientUuid;
    }

    public String getClientType() {
        return clientType;
    }

    public boolean isAuthenticated() {
        return authenticated;
    }

    public InetSocketAddress getRemoteAddress() {
        return remoteAddress;
    }

    public long getConnectedAt() {
        return connectedAt;
    }

    public long getOperationCount() {
        return operationCount.get();
    }

    /**
     * Returns an unmodifiable view of active listener registrations.
     * Keys are registration IDs, values are map/collection names.
     */
    public Map<String, String> getActiveListeners() {
        return Collections.unmodifiableMap(activeListeners);
    }

    // ── Setters / mutators ──────────────────────────────────────────

    public void setClientUuid(String clientUuid) {
        this.clientUuid = clientUuid;
    }

    public void setClientType(String clientType) {
        this.clientType = clientType;
    }

    public void setAuthenticated(boolean authenticated) {
        this.authenticated = authenticated;
    }

    /**
     * Register an active listener on this connection.
     *
     * @param registrationId the unique registration ID returned to the client
     * @param name           the map or collection name the listener is attached to
     */
    public void registerListener(String registrationId, String name) {
        activeListeners.put(registrationId, name);
    }

    /**
     * Remove a listener registration.
     *
     * @param registrationId the registration ID to remove
     * @return the map/collection name the listener was on, or null if not found
     */
    public String removeListener(String registrationId) {
        return activeListeners.remove(registrationId);
    }

    /**
     * Increment the operation counter and return the new value.
     */
    public long incrementOps() {
        return operationCount.incrementAndGet();
    }

    @Override
    public String toString() {
        return "ClientSession{" +
                "uuid=" + clientUuid +
                ", type=" + clientType +
                ", auth=" + authenticated +
                ", remote=" + remoteAddress +
                ", ops=" + operationCount.get() +
                ", listeners=" + activeListeners.size() +
                '}';
    }
}
