# JorgeCostaMacia.Bus.Kafka.HealthChecks

**Health check for `JorgeCostaMacia.Bus.Kafka`** — reports whether the bus reaches the Kafka brokers, for ASP.NET Core readiness endpoints. The check reads a reachability state that the transport already feeds — the client's *all brokers down* signal flips it down, any successful produce or consumed delivery flips it back up. While the state is down, each check also asks the cluster for its brokers, over the producer's connection with a 5-second timeout, so the check recovers without traffic too. A **separate package** so the transport stays free of the HealthChecks dependency.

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

- **Healthy** — the bus reaches the brokers, *or nothing has been observed yet*: an untouched bus counts as reachable, so a service that has not produced or consumed is not a failure.
- **The registration's failure status** (`Unhealthy` by default; pass `failureStatus` to soften it) — the client reported **every** broker down (librdkafka's *all brokers down*); the client keeps reconnecting on its own, and the first successful produce or consumed delivery, or the first check whose probe gets an answer from the cluster, flips the check back to healthy. The result's data carries the UTC instant of the flip under `changedAt`, so the endpoint shows how long the outage has held.

A single failed produce does **not** flip the check — only the client's whole-broker-set signal does; per-message failures belong to the bus's retry and parking lanes.

The state is one per bus, shared by the producer and every consumer: a signal from any of them flips it. The consumers connect one startup slot at a time (the transport's `StartupMaxConcurrency`), so the check of a service with many consumers can report healthy before all of them have joined their groups.

The check registers under the name `bus-kafka` (override it with `name` when one service runs several buses).

## Requirements

The **.NET 10** or **.NET 11** SDK.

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
