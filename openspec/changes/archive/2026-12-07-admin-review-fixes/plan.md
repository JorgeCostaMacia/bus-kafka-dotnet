---
name: "admin-review-fixes"
description: "Fixes from the review of the 9.0.0 Admin package: null arguments throw, TopicCreated leaves out an unknown count, KafkaLog carries the client's severity and runs only with Debug on."
created_at: "2026-12-07T23:55:00Z"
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
last_implementation_at: "2026-12-08T00:10:00Z"
---

# Fixes from the review of the Admin package

## Goal

A review of the unreleased 9.0.0 Admin package found four points. A `null` argument gave three different results. `TopicCreated` could carry `Partitions` `-1` when the read after the creation did not find the topic yet, and every park topic is declared with `-1`. The README promised properties that some events do not have. `KafkaLog` lost the client's own severity, and pushed its log context from the client's threads also when `Debug` was off.

## Decisions

- `AdminContext.ProvisionTopics` throws `ArgumentNullException` for a `null` configuration, logger or map, and logs nothing: an error of the program, not a failure of the run. Before, only the logger threw; the configuration and the map ended as `ProvisionFailed` with the runtime's message.
- `TopicCreated` leaves out `Partitions` when the topic was declared with `-1` and the read does not find it, as it leaves out `ReplicationFactor`. The README says which events leave out which values.
- `KafkaLog` adds `KafkaLevel`, the client's `SyslogLevel`, and returns at once when the logger does not log `Debug`.
- Same pull request and release as `admin-takes-configuration` and `admin-logs-through-ilogger`: 9.0.0.

## Phases

### Phase 1: The review fixes

- [x] `AdminContext.ProvisionTopics` checks the three arguments; `AdminContextTests` covers each one.
- [x] `AdminLogger.TopicCreated` takes `int? partitions`; `TopicProvisioner` passes `null` for `-1`; `TopicRepositoryFake.HidesCreated` and a provisioner test cover it, and `TopicRepositoryFake.CreatedByAnotherRun` covers the `TopicExists` of a topic that another run created first.
- [x] `AdminLogger.KafkaLog` checks `IsEnabled(Debug)` and adds `KafkaLevel`; `CapturingLogger` takes a minimum level; `AdminLoggerTests` covers both.
- [x] The README's table and notes name `KafkaLevel` and the values that an event can leave out.
