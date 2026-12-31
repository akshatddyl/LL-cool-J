package com.akshatddyl.lb.core;

import com.akshatddyl.lb.pool.Backend;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Full-duplex bidirectional TCP proxy bridge powered by Virtual Threads.
 */
public final class ConnectionBridge {
    private static final Logger LOGGER = Logger.getLogger(ConnectionBridge.class.getName());
    public static final int SOCKET_TIMEOUT_MS = 10_000;

    private final BufferPool bufferPool;
    private final LongAdder totalBytesTransferred = new LongAdder();

    public ConnectionBridge(BufferPool bufferPool) {
        this.bufferPool = Objects.requireNonNull(bufferPool, "bufferPool must not be null");
    }

    public void bridge(Socket clientSocket, Socket backendSocket) {
        bridge(clientSocket, backendSocket, null);
    }

    public void bridge(Socket clientSocket, Socket backendSocket, Backend backend) {
        try {
            configureSocket(clientSocket);
            configureSocket(backendSocket);

            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<?> clientToBackend = executor.submit(() -> relay(clientSocket, backendSocket, backend));
                Future<?> backendToClient = executor.submit(() -> relay(backendSocket, clientSocket, backend));
                awaitCompletion(clientToBackend);
                awaitCompletion(backendToClient);
            }
        } catch (SocketException e) {
            LOGGER.log(Level.FINE, "Socket configuration failed: {0}", e.getMessage());
        } finally {
            closeQuietly(backendSocket);
            closeQuietly(clientSocket);
        }
    }

    public long getTotalBytesTransferred() {
        return totalBytesTransferred.sum();
    }

    private void relay(Socket source, Socket destination, Backend backend) {
        byte[] buffer = bufferPool.acquire();
        try {
            InputStream in = source.getInputStream();
            OutputStream out = destination.getOutputStream();
            int bytesRead;
            while ((bytesRead = in.read(buffer)) != -1) {
                out.write(buffer, 0, bytesRead);
                out.flush();
                totalBytesTransferred.add(bytesRead);
                if (backend != null) {
                    backend.addBytesTransferred(bytesRead);
                }
            }
            if (!destination.isClosed() && !destination.isOutputShutdown()) {
                destination.shutdownOutput();
            }
        } catch (SocketTimeoutException e) {
            LOGGER.log(Level.FINEST, "Socket read timed out during relay: {0}", e.getMessage());
        } catch (IOException e) {
            LOGGER.log(Level.FINEST, "Relay interrupted by I/O error: {0}", e.getMessage());
        } finally {
            bufferPool.release(buffer);
        }
    }

    private static void configureSocket(Socket socket) throws SocketException {
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(SOCKET_TIMEOUT_MS);
    }

    private static void awaitCompletion(Future<?> future) {
        try {
            future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            LOGGER.log(Level.FINE, "Bridge relay task failed", e.getCause());
        }
    }

    private static void closeQuietly(Socket socket) {
        if (socket == null) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best-effort cleanup.
        }
    }
}
