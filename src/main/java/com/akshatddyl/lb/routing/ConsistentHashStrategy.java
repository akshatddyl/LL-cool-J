package com.akshatddyl.lb.routing;

import com.akshatddyl.lb.pool.Backend;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Consistent hash ring routing strategy using 32-bit FNV-1a and 100 virtual nodes per backend.
 */
public final class ConsistentHashStrategy implements RoutingStrategy {
    public static final int VIRTUAL_NODES_PER_BACKEND = 100;
    private static final int FNV1A_32_OFFSET_BASIS = 0x811c9dc5;
    private static final int FNV1A_32_PRIME = 0x01000193;

    private final AtomicReference<TreeMap<Integer, Backend>> ringRef = new AtomicReference<>(new TreeMap<>());

    @Override
    public Backend selectBackend(String clientIp, List<Backend> healthyBackends) {
        if (healthyBackends == null || healthyBackends.isEmpty()) {
            return null;
        }
        TreeMap<Integer, Backend> ring = ringRef.get();
        if (ring.isEmpty()) {
            return null;
        }

        Set<Backend> allowedSet = healthyBackends.size() > 16 ? new HashSet<>(healthyBackends) : null;
        int hash = fnv1a32(clientIp != null ? clientIp : "");

        Map.Entry<Integer, Backend> start = ring.ceilingEntry(hash);
        if (start == null) {
            start = ring.firstEntry();
        }
        int startKey = start.getKey();
        Map.Entry<Integer, Backend> current = start;

        while (true) {
            Backend candidate = current.getValue();
            if (candidate.isAlive() && isIncluded(candidate, healthyBackends, allowedSet)) {
                return candidate;
            }
            current = ring.higherEntry(current.getKey());
            if (current == null) {
                current = ring.firstEntry();
            }
            if (current.getKey() == startKey) {
                return null;
            }
        }
    }

    @Override
    public void rebuild(List<Backend> allBackends) {
        TreeMap<Integer, Backend> nextRing = new TreeMap<>();
        if (allBackends != null) {
            for (Backend backend : allBackends) {
                String address = backend.address();
                for (int i = 0; i < VIRTUAL_NODES_PER_BACKEND; i++) {
                    int hash = fnv1a32(address + "#" + i);
                    nextRing.put(hash, backend);
                }
            }
        }
        ringRef.set(nextRing);
    }

    public static int fnv1a32(String value) {
        int hash = FNV1A_32_OFFSET_BASIS;
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        for (byte b : bytes) {
            hash ^= (b & 0xff);
            hash *= FNV1A_32_PRIME;
        }
        return hash;
    }

    private static boolean isIncluded(Backend candidate, List<Backend> healthyBackends, Set<Backend> allowedSet) {
        return allowedSet != null ? allowedSet.contains(candidate) : healthyBackends.contains(candidate);
    }
}
