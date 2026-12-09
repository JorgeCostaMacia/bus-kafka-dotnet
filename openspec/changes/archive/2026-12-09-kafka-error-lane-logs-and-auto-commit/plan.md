---
name: "kafka-error-lane-logs-and-auto-commit"
description: "Logs a subscriber's retry as SubscriberFailed and a broken error lane as ErrorHandlerFailed, and removes the EnableAutoCommit setting, which with false committed no offset."
created_at: "2026-12-09T18:30:20Z"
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
last_implementation_at: "2026-12-09T20:38:15Z"
---

# Error lane logs and auto commit, for 10.0.0

## Goal

The review of the personal repositories found three points that only a major release can fix. A subscriber's retry logs `HandlerFailed` and its park logs `SubscriberFailed`, so a query by `SubscriberFailed` misses its retries. When the error lane itself breaks, Kafka logs `HandlerFailed` or `SubscriberFailed` with the failure of the lane, while RabbitMQ logs `ErrorHandlerFailed`. And `Bus:Consumer:EnableAutoCommit` `false` makes the bus commit no offset at all, because the bus only stores offsets and never commits by itself. After this change the log names are the same in both transports, and the setting that cannot work is gone.

## Decisions

- A retry logs at Warning the name of its lane: `HandlerFailed` for a command, `SubscriberFailed` for an event. The park of the same lane keeps its name at Error, so only the level tells a retry from a park, as the logging-dotnet skill says.
- The generic catch of the command and event error lanes logs `ErrorHandlerFailed`, the name that RabbitMQ and the Kafka worker already use for a lane that breaks. The description `HandedToFaultHandler` stays.
- `EnableAutoCommit` is removed from `ConsumerConfiguration` and `ConsumerConfigurationDefaults`, and the consumer client always runs with `EnableAutoCommit` `true`. Discarded: keep the property and reject `false` at startup. Nothing can make `false` work, so a setting with one valid value is noise. A configuration that still sets the key gets the only value that works, with no error.
- `EnableAutoOffsetStore` stays configurable: `true` is a real at-most-once choice that the README documents.
- The README sample `OrdersService` gets an explicit constructor and a `private readonly IBus _bus` field, as the repository's style says.
- Breaking: the log values change and two public members are removed, so the release is 10.0.0. Both phases merge before the release pull request, so the release is one major.
- Out of scope: the logs of a parked delivery, the worker's `ErrorHandlerFailed` and `FaultHandlerFailed`, RabbitMQ (its own change), and the logging-dotnet skill, which names only `HandlerFailed`.

## Phases

### Phase 1: The log names of the error lane

A subscriber's retry logs `SubscriberFailed` at Warning, and a broken command or event lane logs `ErrorHandlerFailed` at Error.

**Contracts**

No public type changes. The logs change:

```text
// logs
retry of a command (requeue or schedule): HandlerFailed (Warning), as before
retry of an event (requeue or schedule): SubscriberFailed (Warning), was HandlerFailed
error lane broken, handed to the fault handler: ErrorHandlerFailed (Error), was HandlerFailed / SubscriberFailed

// internals
BusLogger.LogRetry(ILogger logger, string message, Exception exception, int retry)
BusLogger.LogRetry(ILogger logger, string message, Exception exception, int retry, DateTime scheduledAt)
```

**Tests**

- `CommandErrorHandlerTests`: a requeue and a schedule log `HandlerFailed` at Warning; a context with no retry count header logs `ErrorHandlerFailed` at Error and reports Faulted.
- `EventErrorHandlerTests`: a requeue and a schedule log `SubscriberFailed` at Warning and no `HandlerFailed`; a context with no retry count header logs `ErrorHandlerFailed` at Error and reports Faulted.

- [x] Give both `BusLogger.LogRetry` overloads a `message` parameter and log it at Warning; `CommandErrorHandler` passes `HandlerFailed` and `EventErrorHandler` passes `SubscriberFailed`.
- [x] Log `ErrorHandlerFailed` in the generic catch of `CommandErrorHandler` and `EventErrorHandler`.
- [x] Add the retry tests with a `RecordingLogger`, copying `Handle_ZeroInterval_RequeuesToTheTopicTail` and `Handle_PositiveInterval_SchedulesTheRetry` in `CommandErrorHandlerTests`, and `Handle_ZeroInterval_RequeuesToTheTopicTailRetargetedToItsGroup` and `Handle_PositiveInterval_SchedulesTheRetryRetargetedToItsGroup` in `EventErrorHandlerTests`. Add the broken lane tests, copying `Handle_MissingRetryCountHeader_ReportsFaulted` in both classes.
- [x] In `src/JorgeCostaMacia.Bus.Kafka/README.md`, write the `OrdersService` sample (line 53) with an explicit constructor, name `ErrorHandlerFailed` where the README says that a delivery breaks the error lane (line 103), and name the retry logs next to the lanes (line 120).
- [x] Run the build, the format check and the tests, and fix what fails.

### Phase 2: Auto commit is always on

The consumer client always commits the stored offsets, and the configuration has no setting to turn that off.

**Contracts**

```text
// public API, removed
bool? ConsumerConfiguration.EnableAutoCommit { get; init; }
const bool ConsumerConfigurationDefaults.EnableAutoCommit

// consumer client
ConsumerConfig.EnableAutoCommit = true, always
```

**Tests**

- `ConsumerConfigurationTests`: the unset configuration builds `EnableAutoCommit` `true`; a configuration section with `EnableAutoCommit` `false` still builds `true`.

- [x] Remove `EnableAutoCommit` from `ConsumerConfiguration` and `ConsumerConfigurationDefaults`, and set `EnableAutoCommit = true` in `ConsumerConfiguration.ConsumerConfig`.
- [x] In `ConsumerConfigurationTests`, remove `EnableAutoCommit` from `ConsumerConfig_SuppliedValues_Win`, and add a test that binds an in-memory `Bus:Consumer` section with the three required keys and `EnableAutoCommit` `false` through `Get<ConsumerConfiguration>()`, as `AddBusContext` does, and gets `true`. The integration `Broker.cs` sets `EnableAutoCommit` on a client of its own and stays as it is.
- [x] Reword the README bullet on `EnableAutoOffsetStore` and `EnableAutoCommit` and the XML doc of `ConsumerWorker.StopAsync`: the bus always commits the stored offsets.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

All phases are done and the change is archived. After this pull request is merged, merge the release pull request.
