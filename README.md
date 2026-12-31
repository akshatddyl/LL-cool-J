<p align="center">
  <img src="./assets/logo.png" alt="LL-cool-J" width="350" />
</p>

# Layer 4 TCP Load Balancer

A production-grade user-space TCP load balancing proxy that distributes connections across a
dynamic backend pool, self-heals from dead backends in under 3 seconds, exposes
per-backend Prometheus metrics, and closes the loop with Prometheus-driven auto-scaling.

## Architecture

![Architecture](./assets/diagram.svg)

## "Trust Me Bro" Benchmarks

| Metric | Details |
| :--- | :--- |
| **3,608 req/s** at 350 concurrent connections | Tested on 2 dummy backends *(bottleneck: `HttpServer`, not the LB)* |
| **5.2 ms** median · **1.16 s** p99 latency | Full duplex, `TCP_NODELAY`, pooled buffers |
| **12 classes** · **0 runtime dependencies** | JDK 25 stdlib only (`ServerSocket`, `Socket`, `HttpServer`, `Executors`) |
| **36 KB** uber-JAR | Single artifact: `java -jar lb-1.0.0.jar` |
| **3/3** integration tests passing | Round-robin · failover · zero-dropped |
| **3 s** failure detection | DNS refresh + TCP health check (both running every 3 s) |


---

## Data plane

- **Virtual threads per connection.** Two per proxied session (client → backend, backend → client) on `Executors.newVirtualThreadPerTaskExecutor()` — scales to six-figure concurrent connections without stack exhaustion.
- **Zero-allocation hot path.** Pre-allocated `ArrayBlockingQueue` pool of **4,096 × 32 KB** buffers; `TCP_NODELAY` disabled Nagle on both sockets; `SoTimeout` prevents leaked idle sockets; `LongAdder` counters for byte/request throughput.
- **Correct TCP semantics.** FIN propagation via `shutdownOutput()` — half-closes pass through cleanly instead of hanging until idle timeout.
- **Resilient connect.** 2 s connect timeout per attempt; on failure the backend is marked `alive = false` immediately and the client retried on **another healthy backend**; if none remain, the socket closes with a `no healthy backends` log — no hang, no infinite retry loop.

## Routing

Three pluggable strategies, selected by `ALGO` env var:

| Strategy | Mechanism | Use case |
|---|---|---|
| **RoundRobin** | Lock-free `AtomicInteger` + `Math.floorMod` (overflow-safe) | uniform workloads |
| **LeastConnections** | min `activeConnections()`, selection-and-reserve under a short `selectionLock` to eliminate the concurrent-burst pile-up race | variable-duration requests |
| **ConsistentHash** | 100 virtual nodes per backend, 32-bit FNV-1a, atomic `AtomicReference<TreeMap>`, clockwise `ceilingEntry` walk that skips unhealthy nodes | sticky sessions by source IP |

## Discovery & health

- **Dynamic backend topology.** Polls Docker DNS every 3 s via `InetAddress.getAllByName()` — `--scale backend=4` adds new replicas to rotation with **no LB restart**; removed replicas drop out on the next tick.
- **Active health checks.** TCP connect probe, 1.5 s timeout, 3 s interval — a dead backend is excluded before the next connection sees it.
- **Callback-safe pool.** `onTopologyChange` fires **after** construction, never from the constructor — strategies rebuild their state (consistent-hash ring) atomically when backends appear or disappear.

## Observability

`/metrics` on port 9090, Prometheus text exposition format, per-backend labels:

```
lb_active_connections                                (global)
lb_active_connections{backend="172.18.0.2:9000"}     (per-backend)
lb_requests_total                                    (global)
lb_requests_total{backend="172.18.0.2:9000"}         (per-backend)
lb_bytes_transferred_total                           (global)
lb_bytes_transferred_total{backend="172.18.0.2:9000"}(per-backend)
lb_backend_up{backend="172.18.0.2:9000"}             (health gauge)
```
Served by `com.sun.net.httpserver.HttpServer` with a virtual-thread executor. Scraped by Prometheus every 2 s. Visualized by a **12-panel Grafana dashboard**: live gauges, stacked per-backend throughput, per-backend active connections, request-share donut, color-coded health table, backend health %, and derived metrics (bytes/request, health %).

## Auto-scaling

`autoscaler.sh` closes the loop:

```
Prometheus /api/v1/query?query=sum(lb_active_connections{backend=""})
  → ceil(active / 150), clamped [2, 8]
  → docker compose up -d --no-recreate --scale backend=$DESIRED
```

Polls every 5 s. Verified live: `active=0 → 2 backends`, `active=350 → 3 backends`, back to 2 as connections drain. **No LB restart at any step** — DNS discovery picks up new replicas within one 3 s tick.

## Stack

- **Java 25 LTS** — `maven.compiler.release = 25`
- **Maven** — `maven-shade-plugin 3.6.2`, JUnit 5.12.0, build → `target/lb-1.0.0.jar`
- **Docker** — multi-stage `maven:3.9-eclipse-temurin-25` → `eclipse-temurin:25-jre`; runtime `java -XX:+UseZGC -XX:+AlwaysPreTouch -Xms512m -Xmx512m -jar app.jar`
- **Docker Compose** — `backend` (scalable), `java-lb`, `prometheus`, `grafana`
- **Prometheus** — 2 s scrape interval against `java-lb:9090`
- **Grafana** — `admin` / `admin`, import `grafana-dashboard.json`
