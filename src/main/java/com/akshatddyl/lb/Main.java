package com.akshatddyl.lb;

import com.akshatddyl.lb.core.BufferPool;
import com.akshatddyl.lb.core.ConnectionBridge;
import com.akshatddyl.lb.core.TcpProxyServer;
import com.akshatddyl.lb.metrics.MetricsServer;
import com.akshatddyl.lb.pool.BackendPool;
import com.akshatddyl.lb.routing.ConsistentHashStrategy;
import com.akshatddyl.lb.routing.LeastConnectionsStrategy;
import com.akshatddyl.lb.routing.RoundRobinStrategy;
import com.akshatddyl.lb.routing.RoutingStrategy;
import java.io.IOException;
import java.security.Security;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Entry point for the Java 25 Layer 4 TCP Load Balancer.
 */
public final class Main {
    private static final Logger LOGGER = Logger.getLogger(Main.class.getName());

    static {
        // Ensure dynamic Docker DNS discovery is never stalled by JVM DNS caching.
        Security.setProperty("networkaddress.cache.ttl", "0");
        Security.setProperty("networkaddress.cache.negative.ttl", "0");
    }

    private Main() {
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int lbPort = parsePortEnv("LB_PORT", TcpProxyServer.DEFAULT_PORT);
        int metricsPort = parsePortEnv("METRICS_PORT", MetricsServer.DEFAULT_PORT);
        String algo = resolveAlgo(System.getenv("ALGO"));

        RoutingStrategy routingStrategy = createStrategy(algo);
        BufferPool bufferPool = new BufferPool();
        ConnectionBridge connectionBridge = new ConnectionBridge(bufferPool);
        BackendPool backendPool = BackendPool.fromEnv(routingStrategy::rebuild);
        TcpProxyServer proxyServer = new TcpProxyServer(lbPort, backendPool, routingStrategy, connectionBridge);
        MetricsServer metricsServer = new MetricsServer(
                metricsPort,
                backendPool,
                connectionBridge,
                proxyServer::getTotalRequests
        );

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOGGER.info("Shutting down load balancer...");
            proxyServer.close();
            metricsServer.close();
            backendPool.close();
            shutdownLatch.countDown();
        }, "lb-shutdown"));

        metricsServer.start();
        backendPool.start();
        proxyServer.start();

        LOGGER.log(
                Level.INFO,
                "Load balancer started (lbPort={0}, metricsPort={1}, algo={2})",
                new Object[]{lbPort, metricsPort, algo}
        );

        shutdownLatch.await();
    }

    private static String resolveAlgo(String raw) {
        if (raw == null || raw.isBlank()) {
            return "ROUND_ROBIN";
        }
        return raw.trim().toUpperCase(Locale.ROOT);
    }

    static RoutingStrategy createStrategy(String algo) {
        return switch (algo) {
            case "ROUND_ROBIN" -> new RoundRobinStrategy();
            case "LEAST_CONNECTIONS" -> new LeastConnectionsStrategy();
            case "CONSISTENT_HASH" -> new ConsistentHashStrategy();
            default -> throw new IllegalArgumentException(
                    "Unsupported ALGO value '" + algo
                            + "'. Expected ROUND_ROBIN, LEAST_CONNECTIONS, or CONSISTENT_HASH."
            );
        };
    }

    private static int parsePortEnv(String name, int defaultPort) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return defaultPort;
        }
        try {
            int port = Integer.parseInt(raw.trim());
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException(name + " out of range: " + port);
            }
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer value for " + name + ": " + raw, e);
        }
    }
}
