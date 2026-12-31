package com.akshatddyl.lb.testutil;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Lightweight HTTP backend used for integration testing and Docker Compose scaling demos.
 */
public final class DummyBackend implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(DummyBackend.class.getName());
    public static final int DEFAULT_PORT = 9001;

    private final int configuredPort;
    private final String hostname;
    private volatile HttpServer server;
    private volatile ExecutorService executor;
    private volatile int boundPort = -1;

    public DummyBackend(int port) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        this.configuredPort = port;
        this.hostname = resolveHostname();
    }

    public void start() throws IOException {
        HttpServer httpServer = HttpServer.create(new InetSocketAddress(configuredPort), 0);
        ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
        httpServer.setExecutor(virtualExecutor);
        this.boundPort = httpServer.getAddress().getPort();
        httpServer.createContext("/", this::handleRequest);
        httpServer.start();
        this.server = httpServer;
        this.executor = virtualExecutor;
        LOGGER.log(Level.INFO, "DummyBackend ({0}) listening on port {1}", new Object[]{hostname, boundPort});
    }

    public int getPort() {
        return boundPort;
    }

    public String getHostname() {
        return hostname;
    }

    private void handleRequest(HttpExchange exchange) throws IOException {
        try {
            byte[] body = ("Handled by " + hostname + " on port " + boundPort + "\n")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        } finally {
            exchange.close();
        }
    }

    private static String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            String envHost = System.getenv("HOSTNAME");
            return (envHost != null && !envHost.isBlank()) ? envHost : "unknown";
        }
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

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        DummyBackend backend = new DummyBackend(port);
        backend.start();
        Runtime.getRuntime().addShutdownHook(new Thread(backend::close, "dummy-backend-shutdown"));
        Thread.sleep(Long.MAX_VALUE);
    }
}
