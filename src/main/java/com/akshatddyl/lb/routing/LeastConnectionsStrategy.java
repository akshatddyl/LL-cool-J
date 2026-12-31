package com.akshatddyl.lb.routing;

import com.akshatddyl.lb.pool.Backend;
import java.util.List;

/**
 * Routes each connection to the healthy backend with the fewest active connections,
 * tie-breaking by list order.
 */
public final class LeastConnectionsStrategy implements RoutingStrategy {
    @Override
    public Backend selectBackend(String clientIp, List<Backend> healthyBackends) {
        if (healthyBackends == null || healthyBackends.isEmpty()) {
            return null;
        }
        Backend selected = healthyBackends.getFirst();
        int minConnections = selected.getActiveConnections();
        for (int i = 1; i < healthyBackends.size(); i++) {
            Backend candidate = healthyBackends.get(i);
            int connections = candidate.getActiveConnections();
            if (connections < minConnections) {
                minConnections = connections;
                selected = candidate;
            }
        }
        return selected;
    }
}
