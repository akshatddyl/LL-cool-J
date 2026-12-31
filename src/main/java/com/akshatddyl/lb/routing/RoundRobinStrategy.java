package com.akshatddyl.lb.routing;

import com.akshatddyl.lb.pool.Backend;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

// Lock-free round-robin routing strategy using an AtomicInteger cursor.
public final class RoundRobinStrategy implements RoutingStrategy {
    private final AtomicInteger counter = new AtomicInteger(0);

    @Override
    public Backend selectBackend(String clientIp, List<Backend> healthyBackends) {
        if (healthyBackends == null || healthyBackends.isEmpty()) {
            return null;
        }
        int index = Math.floorMod(counter.getAndIncrement(), healthyBackends.size());
        return healthyBackends.get(index);
    }
}
