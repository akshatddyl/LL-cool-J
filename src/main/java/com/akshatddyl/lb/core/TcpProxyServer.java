package com.akshatddyl.lb.core;

import com.akshatddyl.lb.pool.Backend;
import com.akshatddyl.lb.pool.BackendPool;
import com.akshatddyl.lb.routing.RoutingStrategy;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Layer 4 TCP proxy server accepting client connections and dispatching each to a Virtual Thread.
 */
public final class TcpProxyServer implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(TcpProxyServer.class.getName());
    public static final int DEFAULT_PORT = 8080;
    public static final int BACKEND_CONNECT_TIMEOUT_MS = 2_000;

    private final int configuredPort;
    private final BackendPool backendPool;
    private final RoutingStrategy routingStrategy;
    private final ConnectionBridge connectionBridge;
    private final LongAdder totalRequests = new LongAdder();
    private final Object selectionLock = new Object();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile ServerSocket serverSocket;
    private volatile ExecutorService clientExecutor;
    private volatile Thread acceptThread;

    public TcpProxyServer(
            int port,
            BackendPool backendPool,
            RoutingStrategy routingStrategy,
            ConnectionBridge connectionBridge
    ) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        this.configuredPort = port;
        this.backendPool = Objects.requireNonNull(backendPool, "backendPool must not be null");
        this.routingStrategy = Objects.requireNonNull(routingStrategy, "routingStrategy must not be null");
        this.connectionBridge = Objects.requireNonNull(connectionBridge, "connectionBridge must not be null");
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        ServerSocket bound = new ServerSocket();
        try {
            bound.setReuseAddress(true);
            bound.bind(new InetSocketAddress(configuredPort));
        } catch (IOException e) {
            running.set(false);
            closeQuietly(bound);
            throw e;
        }
        this.serverSocket = bound;
        this.clientExecutor = Executors.newVirtualThreadPerTaskExecutor();
        this.acceptThread = Thread.ofPlatform()
                .name("tcp-proxy-accept")
                .start(this::acceptLoop);
        LOGGER.log(Level.INFO, "TCP proxy server listening on port {0}", bound.getLocalPort());
    }

    public int getLocalPort() {
        ServerSocket current = serverSocket;
        return current != null ? current.getLocalPort() : -1;
    }

    public long getTotalRequests() {
        return totalRequests.sum();
    }

    private void acceptLoop() {
        ServerSocket listener = this.serverSocket;
        ExecutorService executor = this.clientExecutor;
        while (running.get() && listener != null && !listener.isClosed()) {
            try {
                Socket clientSocket = listener.accept();
                executor.submit(() -> handleClient(clientSocket));
            } catch (SocketException e) {
                if (running.get()) {
                    LOGGER.log(Level.WARNING, "Accept loop socket error: {0}", e.getMessage());
                }
                break;
            } catch (IOException e) {
                if (running.get()) {
                    LOGGER.log(Level.WARNING, "Failed to accept client connection", e);
                }
            }
        }
    }

    private void handleClient(Socket clientSocket) {
        String clientIp = extractClientIp(clientSocket);
        Backend selected = selectAndReserve(clientIp, null);
        if (selected == null) {
            LOGGER.warning("no healthy backends");
            closeQuietly(clientSocket);
            return;
        }

        Socket backendSocket = null;
        try {
            backendSocket = connectBackend(selected);
            if (backendSocket == null) {
                Backend failed = selected;
                failed.setAlive(false);
                failed.decrementActiveConnections();
                selected = null;
                LOGGER.log(
                        Level.WARNING,
                        "Failed to connect to backend {0}; retrying once with another healthy backend",
                        failed.address()
                );
                selected = selectAndReserve(clientIp, failed);
                if (selected == null) {
                    LOGGER.warning("no healthy backends");
                    closeQuietly(clientSocket);
                    return;
                }
                backendSocket = connectBackend(selected);
                if (backendSocket == null) {
                    selected.setAlive(false);
                    LOGGER.warning("no healthy backends");
                    closeQuietly(clientSocket);
                    return;
                }
            }

            totalRequests.increment();
            selected.incrementTotalRequests();
            connectionBridge.bridge(clientSocket, backendSocket, selected);
        } finally {
            if (selected != null) {
                selected.decrementActiveConnections();
            }
            closeQuietly(backendSocket);
            closeQuietly(clientSocket);
        }
    }

    private Backend selectAndReserve(String clientIp, Backend excluded) {
        synchronized (selectionLock) {
            List<Backend> healthy = backendPool.getHealthyBackends();
            if (excluded != null && !healthy.isEmpty()) {
                healthy = healthy.stream()
                        .filter(b -> b != excluded && b.isAlive())
                        .toList();
            }
            if (healthy.isEmpty()) {
                return null;
            }
            Backend chosen = routingStrategy.selectBackend(clientIp, healthy);
            if (chosen != null) {
                chosen.incrementActiveConnections();
            }
            return chosen;
        }
    }

    private static Socket connectBackend(Backend backend) {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(backend.getHost(), backend.getPort()), BACKEND_CONNECT_TIMEOUT_MS);
            return socket;
        } catch (IOException e) {
            closeQuietly(socket);
            return null;
        }
    }

    private static String extractClientIp(Socket clientSocket) {
        InetAddress address = clientSocket.getInetAddress();
        return address != null ? address.getHostAddress() : "";
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Best-effort cleanup.
        }
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        closeQuietly(serverSocket);
        Thread thread = acceptThread;
        if (thread != null) {
            try {
                thread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        ExecutorService executor = clientExecutor;
        if (executor != null) {
            executor.shutdownNow();
        }
    }
}
