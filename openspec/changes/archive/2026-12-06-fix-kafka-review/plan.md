---
name: "fix-kafka-review"
description: "Fixes the defects of the Kafka review: deliveries committed past when no lane took them, a stop that cancels finished work, retries and parks that lose fields, a producer that outlives its dispose, a health check that reports Healthy before any reach, and registrations that hide mistakes."
created_at: "2026-12-06T21:40:00Z"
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
last_implementation_at: "2026-12-06T23:30:00Z"
---

# Fix the defects of the Kafka review

## Goal

A full review of the transport after 7.0.0 found defects in the consumers, the producer, the health check, the Quartz retry, the registration and the Admin tool. A delivery that neither its error lane nor its `.fault` park took was stored, so it was lost. The stop cancelled the handler and the park that were about to finish. Retries and the `.error` record serialized the message again and lost the fields that the consumer does not know. A send after the dispose reached a disposed client. The health check reported Healthy before the bus reached any broker. A duplicate registration was silently accepted. The owner decided each point and approved a major release, 8.0.0.

## Decisions

- A delivery that no lane takes is not stored: the consumer seeks back to it and consumes it again, with a backoff from 1 to 30 seconds. A transient failure of the error lane rewinds instead of parking to `.fault`.
- The stop ends the consume only: the delivery in progress keeps a token that is not cancelled, until the host's shutdown timeout runs out. A delivery handed out after the stop began is not handled.
- Each consumer runs on a thread of its own, `kafka-consumer-{topic}`.
- Retries and the `.error` record carry the bytes that arrived. The error headers are cut at 1024 characters and replaced on each failure; a message sent from a handler does not carry them. Type headers use `Type.ToString()`.
- The token of `Send` and `Publish` is honored only before the enqueue. A batch checks its token once and gives each message a new id. A send after the dispose fails with `ObjectDisposedException`.
- The health check starts not up and probes the cluster for up to 5 seconds until a reach. A consumed delivery does not make it healthy.
- The consumers run with `AllowAutoCreateTopics` `false`, the producer with `true` and `LingerMs` `5`. A `GroupInstanceId` of `""` turns static membership off. A `FAIL` client log is a Warning at most.
- The Quartz retry runs once: no retry policy, misfire `NowWithExistingCount`, and an unschedule when the delete fails. `AddRetryContext` fails at startup without Quartz.
- The Admin tool checks the topic names before it calls the broker, fails the run before it connects when a name is invalid, and reports a replication factor that does not fit the cluster as a warning.
- Breaking, so a major release: duplicate registrations throw, the `.error` record and the type headers change, the client defaults change, the health check starts not up, the token of a send changes meaning, and the package needs JorgeCostaMacia.Bus 5.1.0 and JorgeCostaMacia.DDD 12.

## Phases

### Phase 1: The fixes of the review, in one major release

**Contracts**

No public type is removed. The changes are in the registration, the workers, the logs, the health check, the headers and the parked record:

```text
// registration
AddCommandHandler / AddEventSubscriber: InvalidOperationException on a duplicate handler, a reused group id or a second command handler
AddBusContext: InvalidOperationException on a second call
AddRetryContext: InvalidOperationException at host start without AddQuartz

// workers
CommandWorker / EventWorker: no BusHealth parameter
Producer.Start<TResult>(Func<Task<TResult>>): an operation under the producer's gate

// logs
DeliveryRewound (Warning), ScheduleFailed (new text), FAIL client logs at Warning at most

// health
failure status ("The bus has not reached the Kafka brokers yet.") until a reach

// headers and .error record
jcm-message-type, jcm-error-type: Type.ToString()
jcm-error-message: cut at 1024 characters
message: the JSON that arrived
```

**Tests**

- `RewindTests` (integration): a `.fault` park that the broker refuses is consumed again and parked when the topic takes it.
- `LifecycleTests` (integration): the consumer thread name, the health before any traffic, the health without a broker, a send after the host is disposed.
- `CommandWorkerTests`, `EventWorkerTests`: the rewind, the seek failure, the stop tokens, the grace period, a delivery handed out as the stop begins, the thread name.
- `ProducerTests`, `ProducerWorkerTests`, `BrokerProbeTests`: the dispose, the pending sends, the send token and the batch token.
- `CommandErrorHandlerTests`, `EventErrorHandlerTests`, `TransportHeadersTests`: the arrived bytes, the transient failures and the error headers.
- `BusHealthTests`, `BusHealthCheckTests`, `BusContextTests`, `BusTests`, `KafkaLoggerTests`: the health, the registrations, the type headers and the client logs.
- `RetryJobTests`, `RetrySchedulerTests`, `RetryContextTests`: the retry policy, the misfire, the delete and the startup check.
- `TopicProvisioningTests` (integration): a topic that the broker refuses.

- [x] Rewind a delivery that no lane takes, and treat the transient failures of the error lane as transient.
- [x] Split the stop tokens, skip a delivery handed out after the stop, and give each consumer its own thread.
- [x] Park and retry the arrived bytes, cut and replace the error headers, and use `Type.ToString()` in the type headers.
- [x] Fail a send after the dispose, honor the send token only before the enqueue, and check a batch token once.
- [x] Start the health check not up and probe the cluster until a reach.
- [x] Throw on duplicate registrations and on a second `AddBusContext`.
- [x] Change the client defaults, hide the password, and log `FAIL` at Warning.
- [x] Make the Quartz retry run once and check for Quartz at startup.
- [x] Check the topic names and the replication factor in the Admin tool.
- [x] Update the fakes, add the tests, and update the READMEs.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Nothing: the change is implemented and archived.
