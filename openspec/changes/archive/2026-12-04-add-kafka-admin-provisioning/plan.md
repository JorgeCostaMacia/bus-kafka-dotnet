---
name: "add-kafka-admin-provisioning"
description: "Move topic creation out of the services into a new JorgeCostaMacia.Bus.Kafka.Admin package that the contracts' CI/CD runs."
created_at: "2026-12-04T15:58:39Z"
story: "none"

created_by:
  tool: "Claude Code"
  model:
    name: "Claude Opus"
    version: "5.5"
    reasoning_effort: "medium"

implemented_by:
  tool: "Claude Code"
  model:
    name: "Claude Opus"
    version: "5.5"
    reasoning_effort: "medium"
last_implementation_at: "2026-12-04T17:30:00Z"
---

# Topic provisioning from the contracts' CI/CD

## Goal

Today every instance of every service that passes the `admin` lambda sends create-topics requests when it starts, so a deploy of many workers sends the same requests many times to the cluster. This change moves topic creation to a new package, `JorgeCostaMacia.Bus.Kafka.Admin`, that a console program in the contracts repository runs once from its CI/CD, before the services deploy. The transport stops creating topics, and the workers start with less work and no admin permission.

## Decisions

- One package, `JorgeCostaMacia.Bus.Kafka.Admin`, with `AdminConfigurator`, its configuration and the `KafkaAdmin.Provision` entry point. A split into a logic package and a runner package was discarded: nothing else uses the logic.
- The package references the transport (`ProjectReference`, like the other satellites), and the transport can open its internals to it with `InternalsVisibleTo` when it needs one (phase 1 needs none). So `AddCommand<TCommand>` takes a `Command` and `AddEvent<TEvent>` an `Event`, as in the producer map, and the package reuses the producer's security defaults and anything else of the transport that it needs. The price: the transport can never reference the admin package. That is the design, since the transport no longer creates topics; a worker that needs to create topics references the admin package itself. A package that depends only on `JorgeCostaMacia.Bus`, with an `ITracedMessage` constraint, was discarded: `AddCommand` would accept an event.
- The contracts packages keep no admin code. The contracts repository gets a console project that is not packed, `tools/<Contracts>.Kafka.Admin`, with `Program.cs` and one file per context in `Contexts/` (`OrdersContext.MapOrdersContext(this AdminConfigurator)`), which reads the contracts' internal routes through `InternalsVisibleTo`. The partitions live there, not in the contracts. The README shows this layout with invented names.
- Exposing a topic list from each contract (`IReadOnlyDictionary<string, int>`), and reading the topics from the producer map, were discarded: the first puts partitions in the contracts, and the second needs every contract to declare a producer map.
- Configuration comes from the sources of a .NET host (`Host.CreateApplicationBuilder(args)`, with the program's folder as the content root, so `dotnet run --project` from the repository root still finds `appsettings.json`), so the tool has its own `appsettings.json` like any service, and the CI passes the secrets as environment variables. `--dry-run` is taken out of the arguments before the command-line source reads them.
- The section keeps its name, `Bus:Admin`, and its keys, so existing configuration keeps working.
- A partition count that differs from the declared one is a warning, not a failure: Kafka only increases partitions, and an increase changes the key-to-partition mapping, so it stays a person's decision.
- The output is plain lines on standard output, one per topic and one summary, for the CI log. No logger.
- `AllowAutoCreateTopics` stays `true` on producers and consumers: the `.error` and `.fault` park topics are born on the first park.
- One phase: the new package and the removal from the transport go in one pull request, so that the open release pull request (7.0.0) takes one major version.
- Out of scope: a hosted service or an `IServiceCollection` registration for the admin package; changing the partitions or the settings of existing topics; deleting topics; the skills `bus-dotnet` and `bus-kafka-dotnet` in code-harness (a follow-up); the same move in bus-rabbitmq-dotnet.

## Phases

### Phase 1: The admin package creates the topics, and the transport stops creating them

A contracts repository can run `dotnet run --project tools/<Contracts>.Kafka.Admin -- --dry-run`, then without `--dry-run`, and see one line per topic. A service registered with `AddBusContext` no longer takes an `admin` lambda.

**Contracts**

```csharp
// package JorgeCostaMacia.Bus.Kafka.Admin, namespace JorgeCostaMacia.Bus.Kafka.Admin

public static class KafkaAdmin
{
    // 0: every topic created or existing; 1: a configuration error, a declaration error, an unreachable broker or a failed topic.
    public static Task<int> Provision(
        string[] args,
        Action<AdminConfigurator> admin,
        CancellationToken cancellationToken = default);
}

public sealed class AdminConfigurator
{
    public AdminConfigurator AddCommand<TCommand>(string topic, int partitions = -1) where TCommand : Command;
    public AdminConfigurator AddEvent<TEvent>(string topic, int partitions = -1) where TEvent : Event;
}

public sealed record AdminConfiguration
{
    public required string BootstrapServers { get; init; }
    public required string SaslUsername { get; init; }
    public required string SaslPassword { get; init; }
    public SecurityProtocol? SecurityProtocol { get; init; }
    public SaslMechanism? SaslMechanism { get; init; }
    public int? TopicsBatchSize { get; init; }
    public AdminClientConfig AdminClientConfig { get; }
}

// SecurityProtocol and SaslMechanism fall back to ProducerConfigurationDefaults, as today.
public static class AdminConfigurationDefaults
{
    public const int TopicsBatchSize = 25;
}
```

```csharp
// package JorgeCostaMacia.Bus.Kafka (breaking)

// removed: the admin parameter
public static IServiceCollection AddBusContext(
    this IServiceCollection services,
    IConfiguration configuration,
    Action<ProducerConfigurator> producer,
    Action<ConsumerConfigurator>? consumer = null);

// removed: namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Admin
// (AdminConfigurator, AdminConfiguration, AdminConfigurationDefaults), the Bus:Admin section
// and the TopicsEnsured log message.
```

**Tests**

- `JorgeCostaMacia.Bus.Kafka.Admin.Tests` (new, unit): the declaration (a topic declared twice, the default `-1`), the configuration (the source order, a missing required value, the defaults), the `--dry-run` argument, the batch split (60 topics in 25, 25, 10), and the output lines and exit code for each topic result, over a fake admin client.
- `JorgeCostaMacia.Bus.Kafka.IntegrationTests`, `TopicProvisioningTests` rewritten on `KafkaAdmin` against Testcontainers Kafka: a new topic with its partitions, the broker's default count, an existing topic with another count (warning, unchanged), a dry run creates nothing, no park topics, an unreachable broker returns `1`.
- `JorgeCostaMacia.Bus.Kafka.Tests`, `BusContextTests`: the two admin tests go; a service registers no topic-creating hosted service.

**Tasks**

- [x] Create `src/JorgeCostaMacia.Bus.Kafka.Admin` (csproj like `src/JorgeCostaMacia.Bus.Kafka.HealthChecks`, a `ProjectReference` to `src/JorgeCostaMacia.Bus.Kafka` and a package reference to Microsoft.Extensions.Hosting) and `test/JorgeCostaMacia.Bus.Kafka.Admin.Tests` (like `test/JorgeCostaMacia.Bus.Kafka.HealthChecks.Tests`), and add both to `bus-kafka-dotnet.slnx`.
- [x] Move `AdminConfigurator`, `AdminConfiguration` and `AdminConfigurationDefaults` from `src/JorgeCostaMacia.Bus.Kafka/Infrastructure/Admin` to the new package and namespace, with the same constraints. The configurator only collects the topics; `KafkaAdmin.Provision` binds and checks `Bus:Admin`. Move `AdminConfiguratorTests` with them.
- [x] Add `KafkaAdmin.Provision`: read the configuration as a .NET host does, take out `--dry-run`, describe the declared topics, create the missing ones in batches (the loop of `AdminWorker`), and write one line per topic and the summary. An internal overload takes the configuration, the admin client and the output writer for the unit tests.
- [x] Remove the `admin` parameter from `BusContext.AddBusContext` and `BusInfrastructureContext.AddBusInfrastructureContext`, `AdminWorker`, `AdminWorkerTests`, `BusLoggerDescriptions.TopicsEnsured`, and the `Bus:Admin` keys from `KafkaFixture`.
- [x] Rewrite `TopicProvisioningTests` on `KafkaAdmin.Provision`.
- [x] Docs: a README for the new package (the console project in `tools/`, one file per context in `Contexts/`, `InternalsVisibleTo`, its `appsettings.json` and the secrets as environment variables, a CI step that runs `--dry-run` and then the real run, the runner must reach the brokers, the admin user needs create and describe permission on the topics); the transport README (the `Bus:Admin` section and the `admin` lambda go, Topology points to the admin package); the root README, `AGENTS.md` and `CONTRIBUTING.md` list four packages; the `openspec/config.yaml` context lists the new satellite.
- [x] Commit with a `feat!:` title and a `BREAKING CHANGE:` paragraph: `AddBusContext` has no `admin` parameter, the `JorgeCostaMacia.Bus.Kafka.Infrastructure.Admin` types moved to `JorgeCostaMacia.Bus.Kafka.Admin`, and topics are created by `KafkaAdmin.Provision`.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Phase 1 is implemented and the change is archived. After the merge, check that the `-dev` prerelease of `JorgeCostaMacia.Bus.Kafka.Admin` reached nuget.org, since it is the first push of that package ID. Then update the `bus-dotnet` and `bus-kafka-dotnet` skills of code-harness: the topics are declared in the contracts' admin tool, not in `AddBusContext`.
