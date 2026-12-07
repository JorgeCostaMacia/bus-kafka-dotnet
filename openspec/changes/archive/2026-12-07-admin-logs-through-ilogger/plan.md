---
name: "admin-logs-through-ilogger"
description: "The Admin package reports its run through the program's ILogger, with fixed messages and the data as log context properties, as the transport logs, instead of writing lines to the console."
created_at: "2026-12-07T23:30:00Z"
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
last_implementation_at: "2026-12-07T23:40:00Z"
---

# The Admin package logs through the program's logger

## Goal

The Admin package writes its report as plain lines to `Console.Out`, so the library decides where its output goes. With this change the program passes its `ILogger`, as it passes its configuration, and the package logs each event with a fixed message and the data as properties, as `BusLogger` does in the transport. A console with the owner's Serilog setup then shows the provisioning as it shows the bus's logs, and a log platform can index it.

## Decisions

- `AdminContext.ProvisionTopics(IConfiguration configuration, ILogger logger, Action<AdminConfigurator> admin)`. The program passes the `ILogger<T>` of the class that runs it, as elsewhere; no `ILoggerFactory`. The logs take the program's category.
- The messages are fixed and groupable, and the data travels as Serilog `LogContext` properties, as in `BusLogger`: `TopicCreated`, `TopicExists` (Information), `TopicPartitionsDiffer`, `TopicReplicationLow` (Warning), `TopicFailed`, `ProvisionFailed` (Error), `ProvisionCompleted` (Information, or Warning when a topic failed). The console enriches `FromLogContext`; `WithDefaults()` of JorgeCostaMacia.Serilog does.
- The Kafka client's own messages, discarded until now, are logged as `KafkaLog` at `Debug`. The client's errors still reach the run through the error handler, as `ProvisionFailed`.
- The exit code is still the return value. The events and their order are the lines of 8.x.
- Same pull request and release as `admin-takes-configuration`: 9.0.0. The `BREAKING CHANGE` paragraph names the new parameter and the logs that replace the lines.
- Out of scope: a structured result returned to the program (rejected: every console would print it again, and nothing shows until the end of the run).

## Phases

### Phase 1: The Admin package logs through the program's logger

A console passes its `ILogger<Program>`, and its Serilog setup shows the provisioning events.

**Contracts**

```text
// JorgeCostaMacia.Bus.Kafka.Admin: entry point
public static Task<int> AdminContext.ProvisionTopics(IConfiguration configuration, ILogger logger, Action<AdminConfigurator> admin)

// JorgeCostaMacia.Bus.Kafka.Admin: removed
public static Task<int> AdminContext.ProvisionTopics(IConfiguration configuration, Action<AdminConfigurator> admin)

// logs: message (level): log context properties
TopicCreated (Information): Topic, Partitions, ReplicationFactor
TopicExists (Information): Topic, Partitions, ReplicationFactor
TopicPartitionsDiffer (Warning): Topic, Partitions, ReplicationFactor, DeclaredPartitions
TopicReplicationLow (Warning): Topic, ReplicationFactor, Brokers
TopicFailed (Error): Topic, Reason
ProvisionFailed (Error): Reason
ProvisionCompleted (Information | Warning): Created, Existed, Failed
KafkaLog (Debug): KafkaName, KafkaFacility, KafkaMessage
```

**Tests**

- `TopicProvisionerTests`: every case of today, with the logged events, levels and properties in place of the lines, over a Serilog logger with a capturing sink as `test/JorgeCostaMacia.Bus.Kafka.Tests/Support/CapturingSink.cs`.
- `AdminInfrastructureContextTests`: the `appsettings.json` that was not passed, as `ProvisionFailed`.
- `TopicProvisioningTests` (integration): the acceptance test, with a logger passed; the assertions read the broker, as today.

- [x] Add `AdminLogger` with one method per event, as `src/JorgeCostaMacia.Bus.Kafka/Infrastructure/BusLogger.cs` logs with the `LogContext`.
- [x] Change `TopicProvisioner`, `AdminInfrastructureContext` and `AdminContext` to take the `ILogger` in place of the `TextWriter`, and route the client's log handler in `TopicRepository` to `KafkaLog` at `Debug`.
- [x] Update the unit and integration tests.
- [x] Rewrite the output part of the Admin README: the events table, the console's Serilog setup with `ILogger<Program>`, and the migration note.
- [x] Update the `topic-provisioning` spec.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Nothing: the change is implemented and archived.
