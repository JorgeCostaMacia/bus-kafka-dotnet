---
name: "fix-kafka-review-3"
description: "Fixes the defects of the third Kafka review: a park record too large for the broker rewound its partition for ever, the rewind backoff was shared by the partitions, a worker that never started kept its consumer open, and the producer disposed its client under an operation in progress."
created_at: "2026-12-07T10:00:00Z"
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
last_implementation_at: "2026-12-07T12:00:00Z"
---

# Fix the defects of the third Kafka review

## Goal

A third review of the transport after 8.0.0 found that a park record larger than the broker accepts was never parked: the `.error` record holds the message and the failure, so a message near 1 MB or a huge exception message made both lanes fail, and the partition rewound for ever. It also found a rewind backoff shared by the partitions of a consumer, a worker that kept its consumer open when the host disposed it before it started, a producer that disposed its client under a flush in progress, and READMEs that told the handlers to deduplicate by the message id. The owner decided each point and approved a fix release, 8.0.1.

## Decisions

- A park record that the broker refuses with `MsgSizeTooLarge` is produced again to the same topic, cut, on the command and event lanes, error and fault. The cut is reactive: a record that the broker takes does not change. The message is cut at 65,536 characters and the failure's texts at fixed lengths, with a `[truncated, N bytes]` marker. The topic, partition, offset and headers stay. The original stays in its topic at its offset.
- The rewind backoff is counted per `TopicPartition`.
- A worker that the host disposes before its `StartAsync` disposes its consumer and cannot start after that.
- The producer counts its operations instead of a `ReaderWriterLockSlim`: the dispose waits for them, flushes, cancels the pending sends, disposes the client, and then disposes its token source. A flush after the dispose does nothing.
- `BusHealth` uses `System.Threading.Lock`; `TransientFailure` and `TransportHeaders.GuidHeaders` use a `FrozenSet`. No `TimeProvider`.
- `AdminConfiguration` prints through the shared `ConfigurationPrinter`, with the same output.
- The READMEs tell the handlers to deduplicate by a domain key. The Admin README shows how to run the program by hand with Docker; the pipeline keeps `dotnet run`.
- `BusLogger.ConsumerContext` stays as it is.
- Not breaking, so a fix release: no public type changes, and a record that the broker takes is produced as before.

## Phases

### Phase 1: The fixes of the third review, in one fix release

**Contracts**

No public type changes. The changes are in the parked records, the logs and the internal seams:

```text
// parked records
.error / .fault: a record refused with MsgSizeTooLarge is produced again, cut, with "[truncated, N bytes]"

// logs
ParkRecordCut (Warning): the park record was larger than the broker accepts

// internals
ParkRecordCut, RewindBackoff: new internal types
InternalsVisibleTo: JorgeCostaMacia.Bus.Kafka.Admin, JorgeCostaMacia.Bus.Kafka.IntegrationTests
```

**Tests**

- `OversizedParkTests` (integration): a body near the cap and a huge exception message are parked cut to `.error`, and the partition moves on.
- `ShutdownTests` (integration): a handler within the grace period is drained and committed; a handler that outlasts it is cancelled and handled again by the next life.
- `LifecycleTests` (integration): after every broker is reported down, a probe and an acked send set the bus up again.
- `ParkRecordCutTests`, `RewindBackoffTests`: the cut texts and the backoff per partition.
- `CommandErrorHandlerTests`, `EventErrorHandlerTests`, `CommandFaultHandlerTests`, `EventFaultHandlerTests`: the cut park, and a cut record that is refused too.
- `CommandWorkerTests`: the dispose of a worker that never started and of one that stopped.
- `ProducerTests`: the dispose during a flush, and a flush after the dispose.

- [x] Park a cut record when the broker refuses a park record as too large.
- [x] Count the rewind backoff per partition.
- [x] Dispose the consumer of a worker that never started.
- [x] Let the producer wait for its operations, then dispose its client and its token source.
- [x] Use `Lock` and `FrozenSet`, and the shared printer in the Admin tool.
- [x] Add the integration tests for the oversized park, the shutdown and the health.
- [x] Update the READMEs and the specs.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Nothing: the change is implemented and archived.
