package com.hup.server;

import com.hup.cluster.ClusterOperations;
import com.hup.config.ProxyConfig;
import com.hup.dualwrite.DualWriteExecutor;
import com.hup.metrics.ProxyMetrics;
import com.hup.protocol.v1.Protocol1Decoder;
import com.hup.protocol.v1.Protocol1Encoder;
import com.hup.routing.RoutingEngine;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;

/**
 * The main Netty-based TCP server that accepts Hazelcast Protocol 1.0 client connections.
 * <p>
 * The server pipeline is:
 * <ol>
 *   <li>{@link Protocol1Decoder} -- handles CB2 handshake, then decodes framed Protocol 1.0 messages</li>
 *   <li>{@link Protocol1Encoder} -- encodes outbound ByteBuf responses onto the wire</li>
 *   <li>{@link ClientConnectionHandler} -- dispatches decoded messages to lifecycle handlers or cluster backends</li>
 * </ol>
 * <p>
 * Uses separate boss (1 thread for accept) and worker (N threads for I/O) event loop groups.
 */
public class ProxyServer {

    private static final Logger LOG = LoggerFactory.getLogger(ProxyServer.class);

    private final ProxyConfig config;
    private final ClusterOperations legacyClient;
    private final ClusterOperations modernClient;
    private final RoutingEngine router;
    private final DualWriteExecutor dualWriter;
    private final ProxyMetrics metrics;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    public ProxyServer(ProxyConfig config,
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

    /**
     * Start the proxy server, binding to the configured address and port.
     *
     * @throws InterruptedException if binding is interrupted
     */
    public void start() throws InterruptedException {
        String bindAddress = config.getProxy().getBindAddress();
        int port = config.getProxy().getPort();

        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup(Runtime.getRuntime().availableProcessors());

        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast("decoder", new Protocol1Decoder());
                        ch.pipeline().addLast("encoder", new Protocol1Encoder());
                        ch.pipeline().addLast("handler", new ClientConnectionHandler(
                                config, legacyClient, modernClient, router, dualWriter, metrics));
                    }
                })
                .option(ChannelOption.SO_BACKLOG, 128)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.TCP_NODELAY, true);

        ChannelFuture bindFuture = bootstrap.bind(new InetSocketAddress(bindAddress, port)).sync();
        serverChannel = bindFuture.channel();

        LOG.info("Hazelcast Upgrade Proxy listening on {}:{}", bindAddress, port);
    }

    /**
     * Stop the proxy server gracefully.
     * Closes the server socket, then shuts down both event loop groups.
     */
    public void stop() {
        LOG.info("Stopping Hazelcast Upgrade Proxy...");

        if (serverChannel != null) {
            try {
                serverChannel.close().sync();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOG.warn("Interrupted while closing server channel");
            }
        }

        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }

        LOG.info("Hazelcast Upgrade Proxy stopped");
    }

    /**
     * Returns the local address the server is bound to, or null if not started.
     */
    public InetSocketAddress getLocalAddress() {
        if (serverChannel != null) {
            return (InetSocketAddress) serverChannel.localAddress();
        }
        return null;
    }

    /**
     * Returns true if the server channel is open and active.
     */
    public boolean isRunning() {
        return serverChannel != null && serverChannel.isActive();
    }
}
