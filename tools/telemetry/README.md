# Local telemetry stack

`compose-lgtm.yaml` runs the Grafana LGTM stack in one container for development: an OpenTelemetry Collector
on ports 4317 (gRPC) and 4318 (HTTP), Tempo for traces, Prometheus for metrics, Loki for logs, and Grafana on
port 3000.

```
docker compose -f tools/telemetry/compose-lgtm.yaml up -d
```

Point a Spring Boot peer at it with the configuration in [../../docs/observability.md](../../docs/observability.md),
run some work, then open Grafana (http://localhost:3000), choose Explore, pick the Tempo data source and search:

```
{ span.messaging.destination.name = "tasks" }
```

Stop it with `docker compose -f tools/telemetry/compose-lgtm.yaml down`.
