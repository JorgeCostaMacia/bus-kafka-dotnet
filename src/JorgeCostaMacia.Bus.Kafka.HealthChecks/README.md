# JorgeCostaMacia.Bus.Kafka.HealthChecks

**Health check for `JorgeCostaMacia.Bus.Kafka`** — reports whether the bus reaches the Kafka brokers, for ASP.NET Core readiness endpoints. The check reads a reachability state that the transport already feeds — the client's *all brokers down* signal flips it down, a produce that the broker acknowledges or a probe of the cluster that answers flips it back up. While the state is down, each check also asks the cluster for its brokers, over the producer's connection with a 5-second timeout, so the check recovers without traffic too. A **separate package** so the transport stays free of the HealthChecks dependency.

[![NuGet](https://img.shields.io/nuget/v/JorgeCostaMacia.Bus.Kafka.HealthChecks.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka.HealthChecks/)
[![Downloads](https://img.shields.io/nuget/dt/JorgeCostaMacia.Bus.Kafka.HealthChecks.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka.HealthChecks/)
[![Build](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/actions/workflows/release.yml)
[![License](https://img.shields.io/github/license/JorgeCostaMacia/bus-kafka-dotnet.svg)](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/blob/main/LICENSE.txt)

---

## Install

```bash
dotnet add package JorgeCostaMacia.Bus.Kafka.HealthChecks
```

## Usage

One `AddKafkaBus` call plugs the check onto the standard health-check pipeline — after `AddBusContext`, which registers the reachability tracker the check reads. Tag it (typically `"ready"`) to pick which health endpoints run it. Use it for readiness, not for liveness: the client reconnects on its own, and a liveness probe would restart every instance during a broker outage.

```csharp
services.AddBusContext(configuration,
    producer => producer.AddCommand<PlaceOrder>("orders"));

services.AddHealthChecks().AddKafkaBus(tags: new string[] { "ready" });
```

The check reports:

- **Healthy** — the bus reaches the brokers: a produce got the broker's ack, or a probe got an answer from the cluster.
- **The registration's failure status** (`Unhealthy` by default; pass `failureStatus` to soften it) — the bus has not reached the brokers yet (`The bus has not reached the Kafka brokers yet.`), or the client reported **every** broker down (librdkafka's *all brokers down*: `All Kafka brokers are unreachable.`). The client keeps reconnecting on its own. The result's data carries the UTC instant of the last flip under `changedAt`, so the endpoint shows how long the outage has held.

The bus starts not up: it has proved nothing yet. While it is not up, each check probes the cluster over the producer's connections, with a request of up to 5 seconds, and an answer flips it to healthy; so does the first successful produce. So the first check of a new instance waits for the probe: give the readiness probe a timeout above 5 seconds.

A single failed produce does **not** flip the check — only the client's whole-broker-set signal does; per-message failures belong to the bus's retry and parking lanes.

The state is one per bus: a broker-acked produce or a probe answer sets it up, and an *all brokers down* error of the producer or of any consumer sets it down. The consumers connect one startup slot at a time (the transport's `StartupMaxConcurrency`), so the check of a service with many consumers can report healthy before all of them have joined their groups.

The check registers under the name `bus-kafka` (override it with `name` when one service runs several buses).

## Requirements

A project on **.NET 10** or **.NET 11**.

Brings [JorgeCostaMacia.Bus.Kafka](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka/) (the bus over Kafka) and [Microsoft.Extensions.Diagnostics.HealthChecks](https://www.nuget.org/packages/Microsoft.Extensions.Diagnostics.HealthChecks/) transitively.

## About

`JorgeCostaMacia.Bus.Kafka.HealthChecks` is part of **[bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet)** — the Kafka transport of [JorgeCostaMacia.Bus](https://github.com/JorgeCostaMacia/bus-dotnet) over Confluent.Kafka, with its Quartz-backed delayed retry, health checks and topic provisioning; it releases on its own, so a patch here republishes neither the contracts nor the other transport.

- **Repository:** [github.com/JorgeCostaMacia/bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet)
- **Issues & requests:** [open an issue](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues)
- **Contributing:** [CONTRIBUTING.md](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/blob/main/CONTRIBUTING.md)
- **Security:** [report a vulnerability](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/security/advisories/new)

**Author:** Jorge Costa Maciá

- [LinkedIn](https://www.linkedin.com/in/jorge-costa-macia-842817164/)
- [GitHub](https://github.com/JorgeCostaMacia/)
- [Bitbucket](https://bitbucket.org/jorgecostamacia/)
