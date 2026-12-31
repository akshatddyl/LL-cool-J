package com.akshatddyl.lb.core;

import java.util.concurrent.ArrayBlockingQueue;

/**
 * Thread-safe pool of reusable 32 KB byte buffers to avoid hot-path allocations.
 */
public final class BufferPool {
    public static final int DEFAULT_CAPACITY = 4096;
    public static final int DEFAULT_BUFFER_SIZE = 32 * 1024;

    private final ArrayBlockingQueue<byte[]> pool;
    private final int capacity;
    private final int bufferSize;

    public BufferPool() {
        this(DEFAULT_CAPACITY, DEFAULT_BUFFER_SIZE);
    }

    public BufferPool(int capacity, int bufferSize) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        if (bufferSize <= 0) {
            throw new IllegalArgumentException("bufferSize must be positive: " + bufferSize);
        }
        this.capacity = capacity;
        this.bufferSize = bufferSize;
        this.pool = new ArrayBlockingQueue<>(capacity);
        for (int i = 0; i < capacity; i++) {
            this.pool.offer(new byte[bufferSize]);
        }
    }

    public byte[] acquire() {
        byte[] buffer = pool.poll();
        return buffer != null ? buffer : new byte[bufferSize];
    }

    public void release(byte[] buffer) {
        if (buffer != null && buffer.length == bufferSize) {
            pool.offer(buffer);
        }
    }

    public int available() {
        return pool.size();
    }

    public int capacity() {
        return capacity;
    }

    public int bufferSize() {
        return bufferSize;
    }
}
