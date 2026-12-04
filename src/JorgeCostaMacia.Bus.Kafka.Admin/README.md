# JorgeCostaMacia.Bus.Kafka.Admin

**Topic provisioning for `JorgeCostaMacia.Bus.Kafka`.** It creates the Kafka topics of a set of contracts from one console program, which the contracts' CI/CD runs before the services deploy. The services create no topics: they start faster, need no admin permission, and a deploy of many instances does not send the same create requests many times to the cluster. A **separate package**, so the services carry no topic-creation code.

[![NuGet](https://img.shields.io/nuget/v/JorgeCostaMacia.Bus.Kafka.Admin.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka.Admin/)
[![Downloads](https://img.shields.io/nuget/dt/JorgeCostaMacia.Bus.Kafka.Admin.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka.Admin/)
[![Build](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/actions/workflows/release.yml)
[![License](https://img.shields.io/github/license/JorgeCostaMacia/bus-kafka-dotnet.svg)](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/blob/main/LICENSE.txt)

---

## Install

```bash
dotnet add package JorgeCostaMacia.Bus.Kafka.Admin
```

## Usage

The contracts repository gets a console project that is not packed, next to the contracts and outside `src/`, with one file per context in `Contexts/`:

```text
tools/Shop.Contracts.Kafka.Admin/
  Shop.Contracts.Kafka.Admin.csproj
  Program.cs
  appsettings.json
  Contexts/
    OrdersContext.cs
    PaymentsContext.cs
```

```xml
<Project Sdk="Microsoft.NET.Sdk">

  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <IsPackable>false</IsPackable>
  </PropertyGroup>

  <ItemGroup>
    <PackageReference Include="JorgeCostaMacia.Bus.Kafka.Admin" />
    <ProjectReference Include="../../src/Shop.Contracts.Orders/Shop.Contracts.Orders.csproj" />
    <ProjectReference Include="../../src/Shop.Contracts.Payments/Shop.Contracts.Payments.csproj" />
  </ItemGroup>

  <ItemGroup>
    <None Update="appsettings*.json" CopyToOutputDirectory="PreserveNewest" />
  </ItemGroup>

</Project>
```

Each context declares its topics with the routes of its contracts and the partitions of each topic. `AddCommand<TCommand>` and `AddEvent<TEvent>` mirror the producer map, so the two read alike; `partitions` `-1`, the default, takes the broker's default count, and the replication factor is always the broker's. The routes of the contracts are usually `internal`: the contracts open them to this project with `<InternalsVisibleTo Include="Shop.Contracts.Kafka.Admin" />`, so the contracts packages carry no admin code and no partitions.

```csharp
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

namespace Shop.Contracts.Kafka.Admin.Contexts;

public static class OrdersContext
{
    private const int EventPartitions = 4;
    private const int CommandPartitions = 4;

    public static TopicConfigurator MapOrdersContext(this TopicConfigurator topics) => topics
        .AddEvent<OrderPlaced>(OrdersBusPresentationContext.OrderPlacedEventRoute, EventPartitions)
        .AddCommand<PlaceOrder>(OrdersBusPresentationContext.PlaceOrderCommandRoute, CommandPartitions);
}
```

```csharp
using JorgeCostaMacia.Bus.Kafka.Admin;
using Shop.Contracts.Kafka.Admin.Contexts;

return await AdminContext.ProvisionTopics(args, topics => topics
    .MapOrdersContext()
    .MapPaymentsContext());
```

`AdminContext.ProvisionTopics` creates each declared topic that does not exist and leaves the existing ones as they are. It writes one line per topic and a summary to the standard output, and returns the exit code:

```text
created shop.v1.orders.place.command (4 partitions)
exists shop.v1.orders.placed.event (4 partitions)
exists shop.v1.payments.settled.event (8 partitions, declared 4)
failed shop.v1.payments.refund.command: <the broker's reason>
1 created, 2 existed, 1 failed
```

- **`0`**: every declared topic was created or existed.
- **`1`**: a configuration error, a topic declared twice, a broker that could not be reached, or a topic that the broker rejected. A rejected topic does not stop the run: the other topics are still created.
- **A count that differs from the declared one is a warning, not a failure.** The topic keeps its count: Kafka only adds partitions, and adding them moves keys to other partitions, so that stays a person's decision.
- **`--dry-run`** reads the existing topics and writes `would create …` for the missing ones, without creating any.
- **The `.error` and `.fault` park topics are never created.** The services' producers create them on the first park, when the broker allows it, so their presence means a failure.

### Configuration

The `Bus:Admin` section is read as a .NET host reads its configuration, each source over the one before: `appsettings.json` and `appsettings.{DOTNET_ENVIRONMENT}.json` from the program's folder, the environment variables, then the command-line arguments. It requires `BootstrapServers`, `SaslUsername` and `SaslPassword`; `SecurityProtocol` (default `SaslSsl`), `SaslMechanism` (default `ScramSha512`) and `TopicsBatchSize` (default `25` topics per create request) are optional.

```json
{
  "Bus": {
    "Admin": {
      "BootstrapServers": "kafka:9092",
      "SaslUsername": "admin"
    }
  }
}
```

Keep the password out of the file: the pipeline passes it as the environment variable `Bus__Admin__SaslPassword`. The admin user needs the permission to describe the topics (the run reads the existing ones) and to create them; the services' users need neither.

### Run it from the CI/CD

Run it in the contracts' pipeline, before the services deploy, on a runner that reaches the brokers:

```yaml
- name: Provision the Kafka topics
  env:
    DOTNET_ENVIRONMENT: Production
    Bus__Admin__SaslPassword: ${{ secrets.KAFKA_ADMIN_PASSWORD }}
  run: |
    dotnet run --project tools/Shop.Contracts.Kafka.Admin -c Release -- --dry-run
    dotnet run --project tools/Shop.Contracts.Kafka.Admin -c Release
```

## Requirements

The **.NET 10** or **.NET 11** SDK.

Brings [JorgeCostaMacia.Bus.Kafka](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka/) (the message types and the connection defaults) and [Microsoft.Extensions.Hosting](https://www.nuget.org/packages/Microsoft.Extensions.Hosting/) (the configuration sources) transitively.

## About

`JorgeCostaMacia.Bus.Kafka.Admin` is part of **[bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet)** — the Kafka transport of [JorgeCostaMacia.Bus](https://github.com/JorgeCostaMacia/bus-dotnet) over Confluent.Kafka, with its Quartz-backed delayed retry, health checks and topic provisioning; it releases on its own, so a patch here republishes neither the contracts nor the other transport.

- **Repository:** [github.com/JorgeCostaMacia/bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet)
- **Issues & requests:** [open an issue](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues)
- **Contributing:** [CONTRIBUTING.md](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/blob/main/CONTRIBUTING.md)
- **Security:** [report a vulnerability](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/security/advisories/new)

**Author:** Jorge Costa Maciá

- [LinkedIn](https://www.linkedin.com/in/jorge-costa-macia-842817164/)
- [GitHub](https://github.com/JorgeCostaMacia/)
- [Bitbucket](https://bitbucket.org/jorgecostamacia/)
