package com.hup.routing;

/**
 * Describes where an operation should be routed and whose response is authoritative.
 */
public record RoutingDecision(Target target, AuthoritativeSource authority) {

    public enum Target {
        /** Send only to the legacy 3.11 cluster. */
        LEGACY_ONLY,
        /** Send only to the modern 5.x cluster. */
        MODERN_ONLY,
        /** Send to both clusters (dual-write). */
        BOTH,
        /** Handled directly by the proxy (auth, ping, partitions). */
        PROXY_HANDLED
    }

    public enum AuthoritativeSource {
        /** 3.11 response is returned to the client. */
        LEGACY,
        /** 5.x response is returned to the client. */
        MODERN,
        /** Proxy synthesizes the response locally. */
        PROXY
    }
}
