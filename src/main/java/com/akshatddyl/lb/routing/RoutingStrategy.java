package com.akshatddyl.lb.routing;

import com.akshatddyl.lb.pool.Backend;
import java.util.List;

// Strategy for choosing a healthy backend for an incoming TCP connection.
public interface RoutingStrategy {
    Backend selectBackend(String clientIp, List<Backend> healthyBackends);

    default void rebuild(List<Backend> allBackends) {
    }
}
