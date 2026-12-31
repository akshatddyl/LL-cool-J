package com.akshatddyl.lb.metrics;

import com.akshatddyl.lb.core.ConnectionBridge;
import com.akshatddyl.lb.pool.Backend;
import com.akshatddyl.lb.pool.BackendPool;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Exposes Prometheus metrics in text exposition format over HTTP using Virtual Threads.
 */
public final class MetricsServer implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(MetricsServer.class.getName());
    public static final int DEFAULT_PORT = 9090;
    private static final String PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4";

    private final int port;
    private final BackendPool backendPool;
    private final ConnectionBridge connectionBridge;
    private final LongSupplier totalRequestsSupplier;

    private volatile HttpServer server;
    private volatile ExecutorService executor;

    public MetricsServer(
            int port,
            BackendPool backendPool,
            ConnectionBridge connectionBridge,
            LongSupplier totalRequestsSupplier
    ) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        this.port = port;
        this.backendPool = Objects.requireNonNull(backendPool, "backendPool must not be null");
        this.connectionBridge = Objects.requireNonNull(connectionBridge, "connectionBridge must not be null");
        this.totalRequestsSupplier = Objects.requireNonNull(totalRequestsSupplier, "totalRequestsSupplier must not be null");
    }

    public void start() throws IOException {
        HttpServer httpServer = HttpServer.create(new InetSocketAddress(port), 0);
        ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
        httpServer.setExecutor(virtualExecutor);
        httpServer.createContext("/metrics", this::handleMetrics);
        httpServer.start();
        this.server = httpServer;
        this.executor = virtualExecutor;
        LOGGER.log(Level.INFO, "Metrics server listening on port {0} (/metrics)", httpServer.getAddress().getPort());
    }

    public int getLocalPort() {
        HttpServer current = server;
        return current != null ? current.getAddress().getPort() : -1;
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        try {
            String method = exchange.getRequestMethod();
            if (!"GET".equalsIgnoreCase(method) && !"HEAD".equalsIgnoreCase(method)) {
                byte[] body = "Method Not Allowed\n".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(405, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
                return;
            }

            byte[] payload = renderMetrics().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", PROMETHEUS_CONTENT_TYPE);
            if ("HEAD".equalsIgnoreCase(method)) {
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        } finally {
            exchange.close();
        }
    }

    String renderMetrics() {
        List<Backend> backends = backendPool.getAllBackends();
        long activeConnections = 0L;
        for (Backend backend : backends) {
            activeConnections += backend.getActiveConnections();
        }
        long requestsTotal = totalRequestsSupplier.getAsLong();
        long bytesTotal = connectionBridge.getTotalBytesTransferred();

        StringBuilder sb = new StringBuilder(1024);
        sb.append("# HELP lb_active_connections Current number of active proxied connections.\n");
        sb.append("# TYPE lb_active_connections gauge\n");
        sb.append("lb_active_connections ").append(activeConnections).append('\n');
        for (Backend backend : backends) {
            sb.append("lb_active_connections{backend=\"")
                    .append(escapeLabelValue(backend.address()))
                    .append("\"} ")
                    .append(backend.getActiveConnections())
                    .append('\n');
        }

        sb.append("# HELP lb_requests_total Total number of proxied requests handled.\n");
        sb.append("# TYPE lb_requests_total counter\n");
        sb.append("lb_requests_total ").append(requestsTotal).append('\n');
        for (Backend backend : backends) {
            sb.append("lb_requests_total{backend=\"")
                    .append(escapeLabelValue(backend.address()))
                    .append("\"} ")
                    .append(backend.getTotalRequests())
                    .append('\n');
        }

        sb.append("# HELP lb_bytes_transferred_total Total number of bytes transferred across all connections.\n");
        sb.append("# TYPE lb_bytes_transferred_total counter\n");
        sb.append("lb_bytes_transferred_total ").append(bytesTotal).append('\n');
        for (Backend backend : backends) {
            sb.append("lb_bytes_transferred_total{backend=\"")
                    .append(escapeLabelValue(backend.address()))
                    .append("\"} ")
                    .append(backend.getTotalBytes())
                    .append('\n');
        }

        sb.append("# HELP lb_backend_up Health status of each upstream backend (1 = up, 0 = down).\n");
        sb.append("# TYPE lb_backend_up gauge\n");
        for (Backend backend : backends) {
            sb.append("lb_backend_up{backend=\"")
                    .append(escapeLabelValue(backend.address()))
                    .append("\"} ")
                    .append(backend.isAlive() ? 1 : 0)
                    .append('\n');
        }
        return sb.toString();
    }

    private static String escapeLabelValue(String value) {
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n");
    }

    @Override
    public void close() {
        HttpServer current = server;
        if (current != null) {
            current.stop(0);
        }
        ExecutorService currentExecutor = executor;
        if (currentExecutor != null) {
            currentExecutor.shutdownNow();
        }
    }
}
