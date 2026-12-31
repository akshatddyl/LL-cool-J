package com.akshatddyl.lb.pool;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Represents a single upstream TCP backend endpoint and its runtime state.
 */
public final class Backend {
    private final String host;
    private final int port;
    private final String address;
    private final AtomicBoolean alive;
    private final AtomicInteger activeConnections = new AtomicInteger(0);
    private final LongAdder totalRequests = new LongAdder();
    private final LongAdder totalBytes = new LongAdder();

    public Backend(String host, int port) {
        this(host, port, true);
    }

    public Backend(String host, int port, boolean alive) {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("host must not be blank");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        this.host = host.trim();
        this.port = port;
        this.address = this.host + ":" + this.port;
        this.alive = new AtomicBoolean(alive);
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String address() {
        return address;
    }

    public boolean isAlive() {
        return alive.get();
    }

    public void setAlive(boolean alive) {
        this.alive.set(alive);
    }

    public int getActiveConnections() {
        return activeConnections.get();
    }

    public int incrementActiveConnections() {
        return activeConnections.incrementAndGet();
    }

    public int decrementActiveConnections() {
        return activeConnections.decrementAndGet();
    }

    public long getTotalRequests() {
        return totalRequests.sum();
    }

    public void incrementTotalRequests() {
        totalRequests.increment();
    }

    public long getTotalBytes() {
        return totalBytes.sum();
    }

    public void addBytesTransferred(long bytes) {
        if (bytes > 0) {
            totalBytes.add(bytes);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Backend other)) {
            return false;
        }
        return port == other.port && host.equals(other.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(host, port);
    }

    @Override
    public String toString() {
        return "Backend{address='" + address
                + "', alive=" + alive.get()
                + ", activeConnections=" + activeConnections.get()
                + ", totalRequests=" + totalRequests.sum()
                + ", totalBytes=" + totalBytes.sum() + '}';
    }
}
