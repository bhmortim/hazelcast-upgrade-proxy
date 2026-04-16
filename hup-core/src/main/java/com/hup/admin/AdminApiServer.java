package com.hup.admin;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.hup.cluster.ClusterHealthMonitor;
import com.hup.config.ProxyConfig;
import com.hup.dualwrite.RetryQueue;
import com.hup.metrics.ProxyMetrics;
import com.hup.migration.MigrationEngine;
import com.hup.routing.MigrationPhase;
import com.hup.validation.ValidationEngine;
import com.hup.validation.ValidationReport;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * REST API server for administrative operations, built on Netty HTTP.
 *
 * <p>Provides endpoints for phase management, migration control, validation,
 * health checks, metrics, and retry queue monitoring.</p>
 */
public class AdminApiServer {

    private static final Logger LOG = LoggerFactory.getLogger(AdminApiServer.class);
    private static final String CONTENT_TYPE_JSON = "application/json";
    private static final String CONTENT_TYPE_TEXT = "text/plain; version=0.0.4; charset=utf-8";

    private final ProxyConfig config;
    private final PhaseController phaseController;
    private final MigrationEngine migrationEngine;
    private final ValidationEngine validationEngine;
    private final ProxyMetrics metrics;
    private final ClusterHealthMonitor healthMonitor;
    private final RetryQueue retryQueue;
    private final ObjectMapper objectMapper;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    public AdminApiServer(ProxyConfig config,
                          PhaseController phaseController,
                          MigrationEngine migrationEngine,
                          ValidationEngine validationEngine,
                          ProxyMetrics metrics,
                          ClusterHealthMonitor healthMonitor,
                          RetryQueue retryQueue) {
        this.config = config;
        this.phaseController = phaseController;
        this.migrationEngine = migrationEngine;
        this.validationEngine = validationEngine;
        this.metrics = metrics;
        this.healthMonitor = healthMonitor;
        this.retryQueue = retryQueue;
        this.objectMapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    }

    /**
     * Start the admin API server on the configured admin port.
     */
    public void start() throws InterruptedException {
        int port = config.getProxy().getAdminPort();
        String bindAddress = config.getProxy().getBindAddress();

        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup(2);

        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new HttpServerCodec());
                        ch.pipeline().addLast(new HttpObjectAggregator(1024 * 1024));
                        ch.pipeline().addLast(new AdminHandler());
                    }
                });

        serverChannel = bootstrap.bind(bindAddress, port).sync().channel();
        LOG.info("Admin API server started on {}:{}", bindAddress, port);
    }

    /**
     * Stop the admin API server.
     */
    public void stop() {
        LOG.info("Stopping admin API server");
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        LOG.info("Admin API server stopped");
    }

    // ── Request handler ─────────────────────────────────────────────

    private class AdminHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
            String uri = req.uri();
            HttpMethod method = req.method();

            try {
                // Phase endpoints
                if (uri.equals("/api/v1/phase") && method == HttpMethod.GET) {
                    handleGetPhase(ctx);
                } else if (uri.equals("/api/v1/phase/advance") && method == HttpMethod.POST) {
                    handleAdvancePhase(ctx);
                } else if (uri.equals("/api/v1/phase/rollback") && method == HttpMethod.POST) {
                    handleRollbackPhase(ctx);
                } else if (uri.equals("/api/v1/phase/gates") && method == HttpMethod.GET) {
                    handleGetGates(ctx);
                }
                // Migration endpoints
                else if (uri.equals("/api/v1/migration/status") && method == HttpMethod.GET) {
                    handleMigrationStatus(ctx);
                } else if (uri.equals("/api/v1/migration/pause") && method == HttpMethod.POST) {
                    handleMigrationPause(ctx);
                } else if (uri.equals("/api/v1/migration/resume") && method == HttpMethod.POST) {
                    handleMigrationResume(ctx);
                }
                // Validation endpoints
                else if (uri.equals("/api/v1/validation/report") && method == HttpMethod.GET) {
                    handleValidationReport(ctx);
                } else if (uri.equals("/api/v1/validation/run") && method == HttpMethod.POST) {
                    handleValidationRun(ctx);
                }
                // Operational endpoints
                else if (uri.equals("/api/v1/health") && method == HttpMethod.GET) {
                    handleHealth(ctx);
                } else if (uri.equals("/api/v1/metrics") && method == HttpMethod.GET) {
                    handleMetrics(ctx);
                } else if (uri.equals("/api/v1/retry-queue/depth") && method == HttpMethod.GET) {
                    handleRetryQueueDepth(ctx);
                }
                // Not found
                else {
                    sendJson(ctx, HttpResponseStatus.NOT_FOUND,
                            Map.of("error", "Not Found", "path", uri));
                }
            } catch (Exception e) {
                LOG.error("Error handling admin request {} {}", method, uri, e);
                sendJson(ctx, HttpResponseStatus.INTERNAL_SERVER_ERROR,
                        Map.of("error", e.getMessage()));
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            LOG.error("Admin handler error", cause);
            ctx.close();
        }

        // ── Phase handlers ──────────────────────────────────────────

        private void handleGetPhase(ChannelHandlerContext ctx) {
            sendJson(ctx, HttpResponseStatus.OK,
                    Map.of("phase", phaseController.getCurrentPhase().name()));
        }

        private void handleAdvancePhase(ChannelHandlerContext ctx) {
            MigrationPhase previous = phaseController.getCurrentPhase();
            try {
                MigrationPhase newPhase = phaseController.advancePhase();
                sendJson(ctx, HttpResponseStatus.OK, Map.of(
                        "phase", newPhase.name(),
                        "previousPhase", previous.name()
                ));
            } catch (IllegalStateException e) {
                sendJson(ctx, HttpResponseStatus.BAD_REQUEST, Map.of(
                        "error", e.getMessage(),
                        "phase", phaseController.getCurrentPhase().name()
                ));
            }
        }

        private void handleRollbackPhase(ChannelHandlerContext ctx) {
            MigrationPhase previous = phaseController.getCurrentPhase();
            try {
                MigrationPhase newPhase = phaseController.rollbackPhase();
                sendJson(ctx, HttpResponseStatus.OK, Map.of(
                        "phase", newPhase.name(),
                        "previousPhase", previous.name()
                ));
            } catch (IllegalStateException e) {
                sendJson(ctx, HttpResponseStatus.BAD_REQUEST, Map.of(
                        "error", e.getMessage(),
                        "phase", phaseController.getCurrentPhase().name()
                ));
            }
        }

        private void handleGetGates(ChannelHandlerContext ctx) {
            MigrationPhase current = phaseController.getCurrentPhase();
            if (!current.canAdvance()) {
                sendJson(ctx, HttpResponseStatus.OK, Map.of(
                        "phase", current.name(),
                        "ready", false,
                        "detail", "Already at final phase"
                ));
                return;
            }

            MigrationPhase target = current.next();
            var gates = new GateChecker(
                    healthMonitor, migrationEngine, validationEngine, retryQueue
            ).checkGates(target);

            Map<String, Object> gatesMap = new LinkedHashMap<>();
            gates.forEach((name, result) -> gatesMap.put(name,
                    Map.of("met", result.met(), "detail", result.detail())));

            boolean ready = gates.values().stream().allMatch(GateChecker.GateResult::met);

            sendJson(ctx, HttpResponseStatus.OK, Map.of(
                    "targetPhase", target.name(),
                    "gates", gatesMap,
                    "ready", ready
            ));
        }

        // ── Migration handlers ──────────────────────────────────────

        private void handleMigrationStatus(ChannelHandlerContext ctx) {
            Map<String, MigrationEngine.MigrationMapStatus> progress = migrationEngine.getProgress();
            Map<String, Object> response = new LinkedHashMap<>();
            response.put("running", migrationEngine.isRunning());
            response.put("paused", migrationEngine.isPaused());
            response.put("maps", progress);
            sendJson(ctx, HttpResponseStatus.OK, response);
        }

        private void handleMigrationPause(ChannelHandlerContext ctx) {
            migrationEngine.pause();
            sendJson(ctx, HttpResponseStatus.OK, Map.of("status", "paused"));
        }

        private void handleMigrationResume(ChannelHandlerContext ctx) {
            migrationEngine.resume();
            sendJson(ctx, HttpResponseStatus.OK, Map.of("status", "resumed"));
        }

        // ── Validation handlers ─────────────────────────────────────

        private void handleValidationReport(ChannelHandlerContext ctx) {
            List<ValidationReport> reports = validationEngine.getLatestReports();
            sendJson(ctx, HttpResponseStatus.OK, Map.of("reports", reports));
        }

        private void handleValidationRun(ChannelHandlerContext ctx) {
            List<ValidationReport> reports = validationEngine.validateAll();
            boolean allPassing = reports.stream().allMatch(ValidationReport::isPassing);
            sendJson(ctx, HttpResponseStatus.OK, Map.of(
                    "reports", reports,
                    "allPassing", allPassing
            ));
        }

        // ── Operational handlers ────────────────────────────────────

        private void handleHealth(ChannelHandlerContext ctx) {
            sendJson(ctx, HttpResponseStatus.OK, Map.of(
                    "legacyHealthy", healthMonitor.isLegacyHealthy(),
                    "modernHealthy", healthMonitor.isModernHealthy(),
                    "status", healthMonitor.getStatus(),
                    "phase", phaseController.getCurrentPhase().name()
            ));
        }

        private void handleMetrics(ChannelHandlerContext ctx) {
            String scrape = metrics.scrape();
            FullHttpResponse response = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                    Unpooled.copiedBuffer(scrape, StandardCharsets.UTF_8));
            response.headers().set(HttpHeaderNames.CONTENT_TYPE, CONTENT_TYPE_TEXT);
            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
            ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
        }

        private void handleRetryQueueDepth(ChannelHandlerContext ctx) {
            sendJson(ctx, HttpResponseStatus.OK, Map.of("depth", retryQueue.depth()));
        }

        // ── Helpers ─────────────────────────────────────────────────

        private void sendJson(ChannelHandlerContext ctx, HttpResponseStatus status, Object body) {
            try {
                byte[] json = objectMapper.writeValueAsBytes(body);
                FullHttpResponse response = new DefaultFullHttpResponse(
                        HttpVersion.HTTP_1_1, status,
                        Unpooled.wrappedBuffer(json));
                response.headers().set(HttpHeaderNames.CONTENT_TYPE, CONTENT_TYPE_JSON);
                response.headers().set(HttpHeaderNames.CONTENT_LENGTH, json.length);
                response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
            } catch (Exception e) {
                LOG.error("Failed to serialize JSON response", e);
                byte[] errorBytes = "{\"error\":\"internal serialization error\"}".getBytes(StandardCharsets.UTF_8);
                FullHttpResponse errorResponse = new DefaultFullHttpResponse(
                        HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR,
                        Unpooled.wrappedBuffer(errorBytes));
                errorResponse.headers().set(HttpHeaderNames.CONTENT_TYPE, CONTENT_TYPE_JSON);
                errorResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, errorBytes.length);
                ctx.writeAndFlush(errorResponse).addListener(ChannelFutureListener.CLOSE);
            }
        }
    }
}
