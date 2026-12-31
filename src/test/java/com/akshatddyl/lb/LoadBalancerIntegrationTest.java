package com.akshatddyl.lb;

import com.akshatddyl.lb.core.BufferPool;
import com.akshatddyl.lb.core.ConnectionBridge;
import com.akshatddyl.lb.core.TcpProxyServer;
import com.akshatddyl.lb.pool.Backend;
import com.akshatddyl.lb.pool.BackendPool;
import com.akshatddyl.lb.routing.ConsistentHashStrategy;
import com.akshatddyl.lb.routing.LeastConnectionsStrategy;
import com.akshatddyl.lb.routing.RoundRobinStrategy;
import com.akshatddyl.lb.testutil.DummyBackend;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoadBalancerIntegrationTest {
    private static final Pattern PORT_PATTERN = Pattern.compile("Handled by .+ on port (\\d+)");

    @Test
    void roundRobinDistributionAndFailoverWithZeroDroppedRequests() throws Exception {
        try (DummyBackend b1 = new DummyBackend(0);
             DummyBackend b2 = new DummyBackend(0);
             DummyBackend b3 = new DummyBackend(0)) {

            b1.start();
            b2.start();
            b3.start();

            List<Backend> backends = List.of(
                    new Backend("127.0.0.1", b1.getPort()),
                    new Backend("127.0.0.1", b2.getPort()),
                    new Backend("127.0.0.1", b3.getPort())
            );

            RoundRobinStrategy strategy = new RoundRobinStrategy();
            BufferPool bufferPool = new BufferPool();
            ConnectionBridge bridge = new ConnectionBridge(bufferPool);

            try (BackendPool pool = new BackendPool(backends, strategy::rebuild);
                 TcpProxyServer proxy = new TcpProxyServer(0, pool, strategy, bridge)) {

                pool.start();
                proxy.start();
                waitForHealthyBackends(pool, 3, Duration.ofSeconds(3));

                int proxyPort = proxy.getLocalPort();

                // Phase 1: 9 sequential connections must distribute evenly (3 each) across all 3 backends.
                Map<Integer, Integer> initialCounts = new HashMap<>();
                for (int i = 0; i < 9; i++) {
                    int handledPort = sendHttpRequest(proxyPort);
                    initialCounts.merge(handledPort, 1, Integer::sum);
                }

                assertEquals(3, initialCounts.getOrDefault(b1.getPort(), 0), "Backend 1 should handle 3 requests");
                assertEquals(3, initialCounts.getOrDefault(b2.getPort(), 0), "Backend 2 should handle 3 requests");
                assertEquals(3, initialCounts.getOrDefault(b3.getPort(), 0), "Backend 3 should handle 3 requests");

                // Phase 2: Kill backend 2 mid-test and verify immediate single-retry failover with zero drops.
                b2.close();

                Map<Integer, Integer> failoverCounts = new HashMap<>();
                for (int i = 0; i < 10; i++) {
                    int handledPort = sendHttpRequest(proxyPort);
                    failoverCounts.merge(handledPort, 1, Integer::sum);
                }

                int totalFailoverResponses = failoverCounts.values().stream().mapToInt(Integer::intValue).sum();
                assertEquals(10, totalFailoverResponses, "Zero requests should be dropped during failover");
                assertEquals(0, failoverCounts.getOrDefault(b2.getPort(), 0), "Stopped backend must not serve traffic");
                assertTrue(failoverCounts.getOrDefault(b1.getPort(), 0) > 0, "Backend 1 should receive failover traffic");
                assertTrue(failoverCounts.getOrDefault(b3.getPort(), 0) > 0, "Backend 3 should receive failover traffic");
                assertTrue(bridge.getTotalBytesTransferred() > 0, "Bytes transferred metric must advance");

                long perBackendBytesSum = backends.stream().mapToLong(Backend::getTotalBytes).sum();
                assertEquals(
                        bridge.getTotalBytesTransferred(),
                        perBackendBytesSum,
                        "Sum of per-backend bytes must match global bytes transferred"
                );
                for (Backend backend : backends) {
                    assertTrue(backend.getTotalBytes() > 0, "Each backend should record transferred bytes: " + backend);
                }
                assertEquals(
                        19L,
                        backends.stream().mapToLong(Backend::getTotalRequests).sum(),
                        "Sum of per-backend requests must equal total served requests"
                );
            }
        }
    }

    @Test
    void leastConnectionsTieBreaksByListOrder() {
        Backend b1 = new Backend("127.0.0.1", 9001);
        Backend b2 = new Backend("127.0.0.1", 9002);
        Backend b3 = new Backend("127.0.0.1", 9003);
        List<Backend> healthy = List.of(b1, b2, b3);

        LeastConnectionsStrategy strategy = new LeastConnectionsStrategy();
        assertEquals(b1, strategy.selectBackend("10.0.0.1", healthy));

        b1.incrementActiveConnections();
        b1.incrementActiveConnections();
        b2.incrementActiveConnections();
        b3.incrementActiveConnections();
        assertEquals(b2, strategy.selectBackend("10.0.0.1", healthy));
    }

    @Test
    void consistentHashSkipsUnhealthyNodesAndReturnsNullWhenAllDown() {
        Backend b1 = new Backend("127.0.0.1", 9001);
        Backend b2 = new Backend("127.0.0.1", 9002);
        List<Backend> backends = List.of(b1, b2);

        ConsistentHashStrategy strategy = new ConsistentHashStrategy();
        strategy.rebuild(backends);

        Backend firstPick = strategy.selectBackend("192.168.1.42", backends);
        assertNotNull(firstPick);

        firstPick.setAlive(false);
        Backend fallbackPick = strategy.selectBackend("192.168.1.42", backends);
        assertNotNull(fallbackPick);
        assertTrue(fallbackPick != firstPick, "Consistent hash should skip unhealthy backend");

        fallbackPick.setAlive(false);
        assertNull(strategy.selectBackend("192.168.1.42", backends), "Should return null when all nodes are unhealthy");
    }

    private static void waitForHealthyBackends(BackendPool pool, int expected, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (pool.getHealthyBackends().size() == expected) {
                return;
            }
            Thread.sleep(20L);
        }
        assertEquals(expected, pool.getHealthyBackends().size(), "Timed out waiting for healthy backends");
    }

    private static int sendHttpRequest(int port) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 2_000);
            socket.setSoTimeout(3_000);

            String request = "GET / HTTP/1.1\r\nHost: localhost:" + port + "\r\nConnection: close\r\n\r\n";
            OutputStream out = socket.getOutputStream();
            out.write(request.getBytes(StandardCharsets.UTF_8));
            out.flush();

            StringBuilder response = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    response.append(line).append('\n');
                }
            }

            String fullResponse = response.toString();
            assertTrue(fullResponse.startsWith("HTTP/1.1 200"), "Expected HTTP 200, got: " + fullResponse);
            Matcher matcher = PORT_PATTERN.matcher(fullResponse);
            assertTrue(matcher.find(), "Response did not match DummyBackend format: " + fullResponse);
            return Integer.parseInt(matcher.group(1));
        }
    }
}
