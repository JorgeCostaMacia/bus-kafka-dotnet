---
name: "admin-takes-configuration"
description: "The Admin package takes the program's IConfiguration and an AdminConfigurator, as AddBusContext does, instead of building its own configuration from the command-line arguments."
created_at: "2026-12-07T22:10:00Z"
story: "none"

created_by:
  tool: "Claude Code"
  model:
    name: "Claude Opus"
    version: "5.5"
    reasoning_effort: "low"

implemented_by:
  tool: "Claude Code"
  model:
    name: "Claude Opus"
    version: "5.5"
    reasoning_effort: "low"
last_implementation_at: "2026-12-07T23:00:00Z"
---

# The Admin package takes the program's configuration

## Goal

`AdminContext.ProvisionTopics(args, topics)` is the only entry point of the libraries that builds its own configuration: it reads `appsettings.json`, the environment variables and the arguments by itself. The other entry points take the program's `IConfiguration` and bind their own section. This change aligns the Admin package with them: the console program of a contracts repository builds its configuration as any .NET program does, user secrets included, and passes it with an `AdminConfigurator` that reads like the producer map.

## Decisions

- `AdminContext.ProvisionTopics(IConfiguration configuration, Action<AdminConfigurator> admin)` replaces `ProvisionTopics(string[] args, Action<TopicConfigurator> topics)`. No overload keeps the old form: one way to call it.
- `TopicConfigurator` is renamed `AdminConfigurator`, with the same `AddCommand` and `AddEvent`. It binds `Bus:Admin` from the configuration, as `ProducerConfigurator` binds `Bus:Producer`. The program does not build an `AdminConfiguration` itself: the binding, the defaults and the checks stay in one place.
- A missing or incomplete `Bus:Admin` stays a `failed:` line and exit code `1`, never an exception.
- The package drops its `Microsoft.Extensions.Hosting` reference: it no longer builds a host configuration. The configuration binder comes through the transport.
- The README shows the console in `src/<Contracts>.Kafka.Admin` with `IsPackable` `false`, and a `Contexts/` folder with one file per context. Each file maps the topics of its context with their partitions and `park`. The contracts expose only the topic names (public constants, or internal with `InternalsVisibleTo` to the console), so the contracts do not reference the Admin package, and a new partition count needs no release of the contracts.
- The console sets `ContentRootPath = AppContext.BaseDirectory`, so `dotnet run --project` from the repository root finds the console's `appsettings.json`, as the package did before.
- Breaking, so 9.0.0: a `feat!:` title with a `BREAKING CHANGE` paragraph that gives the migration. The four packages release together under one `VersionPrefix`, so the transport, `HealthChecks` and `Retry.Quartz` also go to 9.0.0 with no change. The owner confirms the release before it is merged.
- Out of scope: the provisioning behavior (lines, counts, defaults, validations, park topics, exit codes); the bus skills in code-harness, which are updated later with the rest of the bus skills; the console programs in the owner's contracts repositories.

## Phases

### Phase 1: The Admin package takes the program's configuration

A contracts repository's console passes `builder.Configuration` and an `AdminConfigurator` map, and provisions the same topics as before.

**Contracts**

```text
// JorgeCostaMacia.Bus.Kafka.Admin: entry point
public static Task<int> AdminContext.ProvisionTopics(IConfiguration configuration, Action<AdminConfigurator> admin)

// JorgeCostaMacia.Bus.Kafka.Admin: removed
public static Task<int> AdminContext.ProvisionTopics(string[] args, Action<TopicConfigurator> topics)
public sealed class TopicConfigurator

// JorgeCostaMacia.Bus.Kafka.Admin: renamed from TopicConfigurator, same members
public sealed class AdminConfigurator
public AdminConfigurator AddCommand<TCommand>(string topic, int partitions, bool park) where TCommand : Command
public AdminConfigurator AddEvent<TEvent>(string topic, int partitions, bool park) where TEvent : Event
```

**Tests**

- `AdminConfiguratorTests` (renamed from `TopicConfiguratorTests`): the declaration rules, unchanged.
- `AdminInfrastructureContextTests`: the configuration comes only from the argument; an `appsettings.json` in the folder with an empty configuration passed fails with `Bus:Admin` named. The tests of the host configuration (an environment variable over `appsettings.json`, a malformed `appsettings.json`) go away with the behavior.
- `TopicProvisionerTests`: unchanged behavior, over `AdminConfigurator`.
- `TopicProvisioningTests` (integration): the acceptance test, with the connection in an in-memory configuration in place of command-line arguments.

- [x] Rename `TopicConfigurator` to `AdminConfigurator`, and let it bind `Bus:Admin` as `src/JorgeCostaMacia.Bus.Kafka/Infrastructure/Producers/ProducerConfigurator.cs` binds `Bus:Producer`.
- [x] Change `AdminContext.ProvisionTopics` and `AdminInfrastructureContext` to take the `IConfiguration`, remove `BuildConfiguration`, and remove the `Microsoft.Extensions.Hosting` reference of the Admin package.
- [x] Update the unit and integration tests.
- [x] Rewrite the Admin README: the console in `src/` with `IsPackable` `false`, the `Contexts/` folder, the routes in the contracts, `Program.cs` with `Host.CreateApplicationBuilder`, the CI/CD step and the Docker section on `src/`, and a migration note from 8.x.
- [x] Update the package description in the csproj and the `topic-provisioning` spec.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Nothing: the change is implemented and archived.
