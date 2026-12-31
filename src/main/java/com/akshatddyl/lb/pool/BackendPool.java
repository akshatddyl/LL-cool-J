package com.akshatddyl.lb.pool;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Maintains the upstream backend pool via static configuration or Docker DNS discovery,
 * running active TCP health checks every 3 seconds.
 */
public final class BackendPool implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(BackendPool.class.getName());
    public static final long DISCOVERY_INTERVAL_SECONDS = 3L;
    public static final int HEALTH_CHECK_TIMEOUT_MS = 1_500;

    private final String dnsHostname;
    private final int dnsPort;
    private final Consumer<List<Backend>> onTopologyChange;
    private final Object lock = new Object();
    private final Map<String, Backend> backendsByAddress = new LinkedHashMap<>();
    private volatile List<Backend> allBackends;

    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean initialCallbackFired = new AtomicBoolean(false);

    public BackendPool(List<Backend> staticBackends, Consumer<List<Backend>> onTopologyChange) {
        this.dnsHostname = null;
        this.dnsPort = -1;
        this.onTopologyChange = onTopologyChange != null ? onTopologyChange : list -> {};
        if (staticBackends != null) {
            for (Backend backend : staticBackends) {
                Objects.requireNonNull(backend, "backend must not be null");
                backendsByAddress.putIfAbsent(backend.address(), backend);
            }
        }
        this.allBackends = List.copyOf(backendsByAddress.values());
        this.scheduler = createScheduler();
    }

    public BackendPool(String dnsHostname, int dnsPort, Consumer<List<Backend>> onTopologyChange) {
        if (dnsHostname == null || dnsHostname.isBlank()) {
            throw new IllegalArgumentException("dnsHostname must not be blank");
        }
        if (dnsPort <= 0 || dnsPort > 65535) {
            throw new IllegalArgumentException("dnsPort out of range: " + dnsPort);
        }
        this.dnsHostname = dnsHostname.trim();
        this.dnsPort = dnsPort;
        this.onTopologyChange = onTopologyChange != null ? onTopologyChange : list -> {};
        this.allBackends = List.of();
        this.scheduler = createScheduler();
    }

    public static BackendPool fromEnv(Consumer<List<Backend>> onTopologyChange) {
        String backendDns = System.getenv("BACKEND_DNS");
        if (backendDns != null && !backendDns.isBlank()) {
            String portEnv = System.getenv("BACKEND_PORT");
            if (portEnv == null || portEnv.isBlank()) {
                throw new IllegalArgumentException("BACKEND_PORT must be set when BACKEND_DNS is configured");
            }
            int port = parsePort(portEnv.trim(), "BACKEND_PORT");
            LOGGER.log(Level.INFO, "Configured DNS backend discovery for {0}:{1}", new Object[]{backendDns.trim(), port});
            return new BackendPool(backendDns.trim(), port, onTopologyChange);
        }

        String staticTargets = System.getenv("BACKENDS");
        List<Backend> backends = parseStaticBackends(staticTargets);
        LOGGER.log(Level.INFO, "Configured static backend pool with {0} backend(s)", backends.size());
        return new BackendPool(backends, onTopologyChange);
    }

    public static List<Backend> parseStaticBackends(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        List<Backend> parsed = new ArrayList<>();
        String[] entries = raw.split(",");
        for (String entry : entries) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int sep = trimmed.lastIndexOf(':');
            if (sep <= 0 || sep == trimmed.length() - 1) {
                throw new IllegalArgumentException("Invalid backend target (expected host:port): " + trimmed);
            }
            String host = trimmed.substring(0, sep).trim();
            if (host.startsWith("[") && host.endsWith("]") && host.length() > 2) {
                host = host.substring(1, host.length() - 1);
            }
            int port = parsePort(trimmed.substring(sep + 1).trim(), "BACKENDS");
            parsed.add(new Backend(host, port));
        }
        return List.copyOf(parsed);
    }

    public void start() {
        if (started.compareAndSet(false, true)) {
            scheduler.scheduleAtFixedRate(
                    this::runDiscoveryAndHealthChecks,
                    0L,
                    DISCOVERY_INTERVAL_SECONDS,
                    TimeUnit.SECONDS
            );
        }
    }

    public List<Backend> getAllBackends() {
        return allBackends;
    }

    public List<Backend> getHealthyBackends() {
        List<Backend> snapshot = allBackends;
        if (snapshot.isEmpty()) {
            return List.of();
        }
        List<Backend> healthy = new ArrayList<>(snapshot.size());
        for (Backend backend : snapshot) {
            if (backend.isAlive()) {
                healthy.add(backend);
            }
        }
        return healthy;
    }

    public void runDiscoveryAndHealthChecks() {
        try {
            List<Backend> topologySnapshot = null;
            boolean shouldNotify = false;

            if (dnsHostname != null) {
                topologySnapshot = refreshFromDns();
                if (topologySnapshot != null) {
                    shouldNotify = true;
                    initialCallbackFired.set(true);
                }
            }

            if (!shouldNotify && initialCallbackFired.compareAndSet(false, true)) {
                topologySnapshot = allBackends;
                shouldNotify = true;
            }

            if (shouldNotify) {
                notifyTopologyChange(topologySnapshot);
            }

            checkHealth(allBackends);
        } catch (Throwable t) {
            LOGGER.log(Level.WARNING, "Unexpected error during backend pool maintenance tick", t);
        }
    }

    private List<Backend> refreshFromDns() {
        final InetAddress[] resolved;
        try {
            resolved = InetAddress.getAllByName(dnsHostname);
        } catch (UnknownHostException e) {
            LOGGER.log(Level.WARNING, "DNS lookup failed for {0}: {1}", new Object[]{dnsHostname, e.getMessage()});
            return null;
        }

        Set<String> resolvedIps = new TreeSet<>();
        for (InetAddress address : resolved) {
            resolvedIps.add(address.getHostAddress());
        }

        synchronized (lock) {
            Set<String> desiredAddresses = new TreeSet<>();
            for (String ip : resolvedIps) {
                desiredAddresses.add(ip + ":" + dnsPort);
            }

            if (backendsByAddress.keySet().equals(desiredAddresses)) {
                return null;
            }

            Map<String, Backend> updated = new LinkedHashMap<>();
            for (String ip : resolvedIps) {
                String key = ip + ":" + dnsPort;
                Backend existing = backendsByAddress.get(key);
                if (existing != null) {
                    updated.put(key, existing);
                } else {
                    Backend added = new Backend(ip, dnsPort);
                    updated.put(key, added);
                    LOGGER.log(Level.INFO, "Discovered new backend {0}", key);
                }
            }

            for (String previousKey : backendsByAddress.keySet()) {
                if (!updated.containsKey(previousKey)) {
                    LOGGER.log(Level.INFO, "Removed backend {0} (no longer returned by DNS)", previousKey);
                }
            }

            backendsByAddress.clear();
            backendsByAddress.putAll(updated);
            allBackends = List.copyOf(backendsByAddress.values());
            return allBackends;
        }
    }

    private void notifyTopologyChange(List<Backend> snapshot) {
        try {
            onTopologyChange.accept(snapshot);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "onTopologyChange callback threw an exception", e);
        }
    }

    private void checkHealth(List<Backend> snapshot) {
        if (snapshot.isEmpty()) {
            return;
        }
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> checks = new ArrayList<>(snapshot.size());
            for (Backend backend : snapshot) {
                checks.add(executor.submit(() -> probeBackend(backend)));
            }
            for (Future<?> check : checks) {
                try {
                    check.get();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    LOGGER.log(Level.FINE, "Health check task failed", e);
                }
            }
        }
    }

    private static void probeBackend(Backend backend) {
        boolean reachable;
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(backend.getHost(), backend.getPort()), HEALTH_CHECK_TIMEOUT_MS);
            reachable = true;
        } catch (IOException e) {
            reachable = false;
        }

        boolean wasAlive = backend.isAlive();
        backend.setAlive(reachable);
        if (wasAlive != reachable) {
            LOGGER.log(
                    Level.INFO,
                    "Backend {0} transitioned alive {1} -> {2}",
                    new Object[]{backend.address(), wasAlive, reachable}
            );
        }
    }

    private static int parsePort(String rawPort, String source) {
        try {
            int port = Integer.parseInt(rawPort);
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException(source + " port out of range: " + port);
            }
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer port in " + source + ": " + rawPort, e);
        }
    }

    private static ScheduledExecutorService createScheduler() {
        return Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon(true).name("backend-pool-scheduler").factory()
        );
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
