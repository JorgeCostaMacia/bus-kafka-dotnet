# JorgeCostaMacia.Bus.Kafka.Admin

**Topic provisioning for `JorgeCostaMacia.Bus.Kafka`.** It creates the Kafka topics of a set of contracts from one console program, which you run by hand, with Docker, or from the contracts' CI/CD before the services deploy. The services create no topics: they start faster, need no admin permission, and a deploy of many instances does not send the same create requests many times to the cluster. A **separate package**, so the services carry no topic-creation code.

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

The contracts repository gets a console project in `src/`, next to the contracts, with one file per context in `Contexts/`. It is not packed, so the contracts' build publishes only the contracts:

```text
src/Shop.Contracts.Kafka.Admin/
  Shop.Contracts.Kafka.Admin.csproj
  Program.cs
  appsettings.json
  Dockerfile
  Contexts/
    OrdersContext.cs
    PaymentsContext.cs
```

```xml
<Project Sdk="Microsoft.NET.Sdk">

  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net10.0</TargetFramework>
    <!-- dotnet pack packs a console project too: this one is a program, not a package. -->
    <IsPackable>false</IsPackable>
  </PropertyGroup>

  <ItemGroup>
    <PackageReference Include="JorgeCostaMacia.Bus.Kafka.Admin" />
    <PackageReference Include="Microsoft.Extensions.Hosting" />
    <ProjectReference Include="../Shop.Contracts.Orders/Shop.Contracts.Orders.csproj" />
    <ProjectReference Include="../Shop.Contracts.Payments/Shop.Contracts.Payments.csproj" />
  </ItemGroup>

  <ItemGroup>
    <None Update="appsettings*.json" CopyToOutputDirectory="PreserveNewest" />
  </ItemGroup>

</Project>
```

Each context declares its topics with the routes of its contracts. The contracts hold only the topic names, which the producer map uses too; the partitions and `park` live here, so a new count needs no release of the contracts. `AddCommand<TCommand>` and `AddEvent<TEvent>` mirror the producer map, so the two read alike, and each declaration states two things:

- **`partitions`**: `-1` takes the broker's default count, or `1` to `100000`. The replication factor is always the broker's: the run reports it, and warns when it is `1` on a cluster of more than one broker, where the loss of one broker loses messages.
- **`park`**: `true` also creates the `{topic}.error` and `{topic}.fault` park topics, with the broker's default count. Set it for each topic that a service consumes, so that a service can park a failed delivery without the permission to create topics.

A wrong declaration (a blank name, a name with a character other than ASCII letters, digits, `.`, `_` and `-`, a name of `.` or `..`, a name longer than 249 characters — 243 with `park`, for the `.error` suffix — a count out of range, a name declared twice, the park topics included) fails the run before it connects to the broker. The routes of the contracts are usually `internal`: the contracts open them to this project with `<InternalsVisibleTo Include="Shop.Contracts.Kafka.Admin" />`, so the contracts packages carry no admin code and no partitions.

```csharp
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

namespace Shop.Contracts.Kafka.Admin.Contexts;

public static class OrdersContext
{
    private const int EventPartitions = 4;
    private const int CommandPartitions = 4;

    public static AdminConfigurator MapOrdersAdminContext(this AdminConfigurator admin) => admin
        .AddEvent<OrderPlaced>(OrdersBusPresentationContext.OrderPlacedEventRoute, EventPartitions, park: true)
        .AddCommand<PlaceOrder>(OrdersBusPresentationContext.PlaceOrderCommandRoute, CommandPartitions, park: true);
}
```

`Program.cs` builds the configuration as any .NET program does, and passes it with the map of the contexts, as a service passes its configuration and its producer map to `AddBusContext`:

```csharp
using JorgeCostaMacia.Bus.Kafka.Admin;
using Microsoft.Extensions.Hosting;
using Shop.Contracts.Kafka.Admin.Contexts;

HostApplicationBuilder builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings()
{
    Args = args,
    // the program's folder, so dotnet run --project from the repository root finds its appsettings.json.
    ContentRootPath = AppContext.BaseDirectory
});

return await AdminContext.ProvisionTopics(builder.Configuration, admin => admin
    .MapOrdersAdminContext()
    .MapPaymentsAdminContext());
```

`AdminContext.ProvisionTopics` creates each declared topic that does not exist and leaves the existing ones as they are. It writes one line per topic and a summary to the standard output, and returns the exit code:

```text
created shop.v1.orders.place.command (4 partitions, replication 3)
exists shop.v1.orders.placed.event (4 partitions, replication 3)
exists shop.v1.payments.settled.event (8 partitions, replication 3, declared 4)
failed shop.v1.payments.refund.command: <the broker's reason>
1 created, 2 existed, 1 failed
```

- **`0`**: every declared topic was created or existed.
- **`1`**: a configuration or declaration error, rejected credentials, a broker that could not be reached, or a topic that the broker rejected. A rejected topic does not stop the run: the other topics are still created.
- **A count that differs from the declared one is a warning, not a failure.** The topic keeps its count: Kafka only adds partitions, and adding them moves keys to other partitions, so that stays a person's decision.
- **A replication factor of `1` on a cluster of more than one broker is a warning, not a failure**: a `warning <topic>: replication factor 1 on a cluster of <n> brokers` line. The broker's `default.replication.factor` decides it.
- **Every other failure is one `failed: …` line**, never a stack trace or the client's own log lines. Rejected credentials end the run at once; a broker that does not answer ends it after the 30-second read timeout, with the client's last error as the reason.

### Configuration

The package reads the `Bus:Admin` section only from the configuration that the program passes. With `Host.CreateApplicationBuilder`, as above, each source is over the one before: `appsettings.json` and `appsettings.{DOTNET_ENVIRONMENT}.json` from the program's folder, the user secrets in `Development` (when the project has a `UserSecretsId`), the environment variables, then the command-line arguments. The section requires `BootstrapServers`, `SaslUsername` and `SaslPassword`; `SecurityProtocol` (default `SaslSsl`), `SaslMechanism` (default `ScramSha512`) and `TopicsBatchSize` (default `25` topics per create request) are optional.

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

Keep the password out of the file: the pipeline passes it as the environment variable `Bus__Admin__SaslPassword`, and a local run takes it from the user secrets (`dotnet user-secrets set Bus:Admin:SaslPassword <the password>`). The admin user needs the permission to describe the topics (the run reads the existing ones) and to create them. The services' users need neither when every topic that they consume is declared with `park`: else a service creates the park topic on its first park, and needs the permission to create it.

### Run it from the CI/CD

Run it in the contracts' pipeline, before the services deploy, on a runner that reaches the brokers:

```yaml
- name: Provision the Kafka topics
  timeout-minutes: 5
  env:
    DOTNET_ENVIRONMENT: Production
    Bus__Admin__SaslPassword: ${{ secrets.KAFKA_ADMIN_PASSWORD }}
  run: dotnet run --project src/Shop.Contracts.Kafka.Admin -c Release --no-launch-profile
```

`--no-launch-profile` keeps a local `launchSettings.json` out of the run, so its environment does not override the pipeline's.

The client connects to the bootstrap address first, then to **each broker by the name that the broker advertises** (`advertised.listeners`). Every one of those names must resolve on the runner, not only the bootstrap one, or the run ends with a timeout. When they are private names with no DNS entry, map them before the run, for example from a repository variable `HOSTS` with lines in the `/etc/hosts` format (`10.0.0.11 kafka-1.example.internal`):

```yaml
- name: Map the hosts
  run: echo "${{ vars.HOSTS }}" | sudo tee -a /etc/hosts
```

### Run it by hand with Docker

To create or recreate the topics without the pipeline, build the program as an image. Put the `Dockerfile` in the program's folder; it builds from the repository root, so the program's references to the contracts resolve:

```dockerfile
# Build from the repository root: docker build -f src/Shop.Contracts.Kafka.Admin/Dockerfile -t shop-contracts-kafka-admin .
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY . .
RUN dotnet publish src/Shop.Contracts.Kafka.Admin -c Release -o /app/publish -p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/runtime:10.0
USER $APP_UID
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "Shop.Contracts.Kafka.Admin.dll"]
```

For a program that targets .NET 11, use the `11.0` tags. Put a `.dockerignore` in the repository root, so that the build outputs, the local settings and the secrets stay out of the image:

```text
**/bin
**/obj
**/.vs
**/.vscode
**/*.user
**/launchSettings.json
**/.git
**/.idea
**/.env
```

Build the image from the repository root, then run it:

```powershell
docker build -f src/Shop.Contracts.Kafka.Admin/Dockerfile -t shop-contracts-kafka-admin .
$env:Bus__Admin__SaslPassword = '<the admin password>'
docker run --rm -e Bus__Admin__SaslPassword shop-contracts-kafka-admin
```

- **`-e Bus__Admin__SaslPassword` with no value** gives the container the variable of your shell, so the password is not in the command line or in the shell history.
- **The arguments after the image name override the settings**, as the command-line arguments of `dotnet run` do: `docker run --rm -e Bus__Admin__SaslPassword shop-contracts-kafka-admin --Bus:Admin:BootstrapServers=kafka-1.example.internal:9092`. To use the settings of an environment, add `-e DOTNET_ENVIRONMENT=Production`.
- **Every name that a broker advertises must resolve in the container**, as on a runner. Map private names with `--add-host kafka-1.example.internal:10.0.0.11`, one per broker, or attach the container to the brokers' Docker network with `--network <network>`.
- **The exit code of `docker run` is the exit code of the run**, `0` or `1`, so a script can check it.
- **The run never deletes or changes a topic**: it creates the declared topics that do not exist, and reports the others. To recreate a topic, for example with another partition count, delete it first with the Kafka tools (`kafka-topics --delete`), then run the image. A delete also deletes every message of the topic.

The pipeline keeps `dotnet run`: the image is for a run by hand.

## Migrate from 8.x

9.0.0 takes the program's configuration, as `AddBusContext` does, instead of building its own from the arguments:

- **`AdminContext.ProvisionTopics(args, topics => ...)`** becomes `AdminContext.ProvisionTopics(builder.Configuration, admin => ...)`, with the `builder` of `Program.cs` above, and a `Microsoft.Extensions.Hosting` reference in the console project.
- **`TopicConfigurator`** becomes `AdminConfigurator`, in the namespace `JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure`, with the same `AddCommand` and `AddEvent`.
- **A malformed `appsettings.json`** now fails when the program builds its configuration, before the package runs: the run ends with the host's exception, not with a `failed:` line.

## Requirements

The **.NET 10** or **.NET 11** SDK.

Brings [JorgeCostaMacia.Bus.Kafka](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka/) (the message types and the connection defaults) transitively. The console project references [Microsoft.Extensions.Hosting](https://www.nuget.org/packages/Microsoft.Extensions.Hosting/) itself, for `Host.CreateApplicationBuilder`.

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
