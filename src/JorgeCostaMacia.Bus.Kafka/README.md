# JorgeCostaMacia.Bus.Kafka

**Kafka transport for `JorgeCostaMacia.Bus`** — the concrete command/event bus over [Confluent.Kafka](https://www.nuget.org/packages/Confluent.Kafka/): the `Command`/`Event` base records, the `Transport`, the `CommandContext<T>`/`EventContext<T>`, the ergonomic `CommandHandler<T>`/`EventSubscriber<T>` bases, and the producer/consumer wiring. A topic-per-message-type topology — each message maps to one topic, each handler runs as its own consumer group holding its own offsets; commands are consumed by a single group (point-to-point), events by one group per subscriber (pub/sub, since Kafka delivers every record to every group on the topic). **Reference this one package** to run the bus on Kafka — it brings the `JorgeCostaMacia.Bus.*` contracts transitively.

[![NuGet](https://img.shields.io/nuget/v/JorgeCostaMacia.Bus.Kafka.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka/)
[![Downloads](https://img.shields.io/nuget/dt/JorgeCostaMacia.Bus.Kafka.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka/)
[![Build](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/actions/workflows/release.yml)
[![License](https://img.shields.io/github/license/JorgeCostaMacia/bus-kafka-dotnet.svg)](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/blob/main/LICENSE.txt)

---

## Install

```bash
dotnet add package JorgeCostaMacia.Bus.Kafka
```

## Usage

One `AddBusContext` call registers the whole bus over the `Bus:Producer` / `Bus:Consumer` configuration sections. The **producer** lambda maps each message this service sends or publishes to its topic; the optional **consumer** lambda registers this service's handlers, each on its own consumer group (name it after the consuming group, e.g. `orders.handler`, `billing.on.orders.placed.subscriber`) — omit it for a send-only service, which then needs no `Bus:Consumer` section. Events mirror commands with the `AddEvent<TEvent>` / `AddEventSubscriber<TEvent, TEventSubscriber>` pair: Kafka delivers each record on the topic to every consumer group subscribed to it, so one group per subscribing service. An event whose `AggregateConsumers` is not empty reaches only the subscriber groups it names: every other group skips and acks it without handling it. Commands are never filtered.

```csharp
services.AddBusContext(configuration,
    producer => producer.AddCommand<PlaceOrder>("orders"),
    consumer => consumer.AddCommandHandler<PlaceOrder, PlaceOrderHandler>("orders.handler", retryIntervals: ImmutableList.Create(TimeSpan.Zero, TimeSpan.Zero)));
```

A message is a record over the `Command` / `Event` base (the serializer's constructor on top, the convenient one below); a handler closes `CommandHandler<T>` / `EventSubscriber<T>` and is scoped — one instance per delivery. Delivery is **at-least-once and unordered**, so handlers must be idempotent — deduplicate by the message id or reconcile by its timestamp. Send and publish through `IBus`, a singleton over the shared producer: inject it anywhere, a handler included. The names live in `JorgeCostaMacia.Bus.Kafka` (`AddBusContext`), `JorgeCostaMacia.Bus.Kafka.Domain` (`IBus`), `.Domain.Commands` and `.Domain.Events`; the contracts' `JorgeCostaMacia.Bus.Domain` has an `IBus` of its own, so do not import both namespaces in one file.

```csharp
public sealed record PlaceOrder : Command
{
    public string OrderId { get; init; }

    [JsonConstructor]
    public PlaceOrder(Guid aggregateId, Guid aggregateCorrelationId, DateTime aggregateOccurredAt, ImmutableList<string> aggregateConsumers, string orderId)
        : base(aggregateId, aggregateCorrelationId, aggregateOccurredAt, aggregateConsumers)
        => OrderId = orderId;

    public PlaceOrder(string orderId)
        : base(aggregateId: null, aggregateCorrelationId: null, aggregateOccurredAt: null, aggregateConsumers: null)
        => OrderId = orderId;
}

public sealed class PlaceOrderHandler : CommandHandler<PlaceOrder>
{
    public override Task Handle(CommandContext<PlaceOrder> context, CancellationToken cancellationToken = default)
        => Task.CompletedTask;   // context.Message, context.Transport, and the envelope facets (ids, conversation, retry count, host)
}
```

```csharp
public sealed class OrdersService(IBus bus)
{
    public Task Place(string orderId, CancellationToken cancellationToken = default)
        => bus.Send(new PlaceOrder(orderId), cancellationToken);
}
```

### Configuration

The sides bind independently: the **`Bus:Producer`** section configures the shared producer (required always), the **`Bus:Consumer`** section configures the consumers (required only when a consumer lambda is supplied — a send-only service omits it). Each section requires `BootstrapServers`, `SaslUsername` and `SaslPassword` (startup fails fast without them); everything else is a curated tuning override that falls back to a default when unset. A few operational defaults are worth knowing before deploying:

- **`SecurityProtocol` `SaslSsl`** — the SASL credentials are only sent under a SASL protocol, over a TLS transport; override to `Plaintext` only against a local broker.
- **`SaslMechanism` `ScramSha512`** — the SASL mechanism both sides authenticate with.
- **`AutoOffsetReset` `Earliest`** (consumer) — where a group starts when it has no stored offset (its first start, or expired offsets): the at-least-once bias, so a brand-new group replays the topic from the beginning rather than skipping everything published before it joined, mirroring RabbitMQ's queue semantics.
- **Static membership — `GroupInstanceId` defaults to the machine name** (as does `ClientId`) — a restart within the session timeout reclaims the consumer's partition assignment with no rebalance. Two instances of the same service must therefore get **distinct** `GroupInstanceId`s (one per container/replica); sharing one fences the members out of the group — a fatal broker error that stops the app. Note a static member does not leave the group on a clean shutdown; eviction is by session timeout.
- **`QueuedMinMessages` `500` and `QueuedMaxMessagesKbytes` `1024`** (consumer) — what each consumer prefetches: it fetches again whenever its queue holds fewer than 500 messages and less than 1 MB — seconds of handling waiting, a cushion should the broker stall — so the bytes cap is the one that bounds memory. librdkafka's own defaults (100000 messages, 64 MB) assume one client per process; here every handler is its own consumer, so a service hosts hundreds of them, and at 64 MB each a reload — or a start or a rebalance with a backlog, when every consumer fills its queue at once — takes a worker to several GB, and at 2 MB a few hundred consumers could still hold close to 1 GB in their queues at such a peak. The cap does not shrink the fetches (1 MB per partition), so it may be overshot by one fetch and a cap below 1 MB saves little; a handler handles one message at a time, so 1 MB still keeps a batch waiting. Raise them for a service that runs few consumers at high throughput.
- **`StartupMaxConcurrency` `2`** (consumer) — how many consumers open their initial broker connection at once. Each handler is its own consumer, so a service hosting many of them would otherwise fire every TLS/SASL handshake in the same instant at startup — enough to overwhelm a small cluster (`ApiVersionRequest` timeouts, transport failures). The gate staggers them: a consumer subscribes only once it has a slot, then connects and joins its group, or waits 30 seconds, and frees its slot for the next. The cost is that the last consumers of a large service join later. Raise it on a cluster that accepts more connections at once.
- **`MaxPollIntervalMs` `300000`** (consumer) — a handler that runs longer than 5 minutes drops its consumer from the group, and its partitions go to another member until the next consume joins the group again. Raise it for slower handlers, and keep it above the producer's `MessageTimeoutMs` (`120000`, 2 minutes): a handler that sends waits for the delivery, so a slow broker fails the send, and the retry takes over, before the consumer leaves its group.
- **`EnableAutoOffsetStore` `false` and `EnableAutoCommit` `true`** (consumer) — the at-least-once pair: the bus stores each offset after the delivery is handled or parked, and the client commits the stored offsets in the background. Both can be overridden for another use case. With `EnableAutoOffsetStore` `true`, the client stores the offset when it hands the delivery out, before the handler runs, so the bus skips its own store: a crash during a handler then loses that delivery — at-most-once.

```json
{
  "Bus": {
    "Producer": {
      "BootstrapServers": "kafka:9092",
      "SaslUsername": "user",
      "SaslPassword": "pass"
    },
    "Consumer": {
      "BootstrapServers": "kafka:9092",
      "SaslUsername": "user",
      "SaslPassword": "pass"
    }
  }
}
```

### Shutdown

When the application stops, every consumer stops reading at once, and their in-flight deliveries finish in parallel; then each consumer is closed, which commits its stored offsets, and the shared producer is flushed last. The host's `HostOptions.ShutdownTimeout` (30 seconds by default) bounds all of it. Raise it above the slowest handler, and above the producer's `MessageTimeoutMs` (`120000`) when the error lane must survive a broker that is slow at shutdown: a requeue or park that has started is not canceled, because a canceled produce of the client is still sent. A consumer that is still busy when the timeout ends is left to the process exit; its deliveries since the last commit are delivered again on the restart.

```csharp
builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromMinutes(3));
```

### Retries and park topics

`retryIntervals` is the retry ladder — one delay per attempt. A `00:00` entry re-produces the delivery to its topic's tail **immediately**, envelope cloned and `RetryCount` incremented; a **positive** delay parks the delivery through the optional `IRetryScheduler` to be re-produced at its time — register [JorgeCostaMacia.Bus.Kafka.Retry.Quartz](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka.Retry.Quartz/) to enable it; with no scheduler registered it parks to `.error` as terminal, since it cannot be delayed. `retryExcludeExceptionTypes` skips the ladder for the listed exception types (inheritance-aware). The default is an empty ladder: the first failure parks. For an event, the retry is targeted to the failing group only (its `jcm-aggregate-consumers` header): the other subscriber groups receive the retry record too, and skip and ack it without handling it.

Each topic has two park topics reached by name suffix. Create them with the topic, through `park: true` in the [JorgeCostaMacia.Bus.Kafka.Admin](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka.Admin/) map; else they are born on the first park, when the broker auto-creates topics and the service's user may create them. A terminal handling failure parks to **`{topic}.error`** as a typed error record — the original message fully typed, the failure stamped in the parked headers (exception type/message, the failing consumer group, the UTC time) with the original envelope cloned alongside; a malformed delivery — undeserializable body, unreadable envelope — and a broken error lane (its produce or schedule failed) park the raw delivery to **`{topic}.fault`**, as a record with the raw body as UTF-8 text, the transport details and the failure. A delivery without the bus's envelope headers, from a foreign producer, breaks the error lane on its first failure, since its retry count cannot be read. The parked headers keep the original envelope, so a drained `.error`/`.fault` topic can be replayed onto the source topic: produce the parked record's `message` (the typed message of `.error`, the raw text of `.fault`) with its headers, not the parked record itself. Before you produce it, set `jcm-retry-count` to `0` and drop the `jcm-error-*` headers: else the replayed message comes back with its retries spent, and parks again on its first failure.

Treat a park topic as **exactly as sensitive as the topic it shadows**: a `.error` record carries the original message body in full — the very same domain data as the primary topic — plus the failure detail (exception type, message, stack trace, the inner-exception chain, and any `Exception.Data`), and a `.fault` record carries the raw delivery verbatim. So `{topic}.error` and `{topic}.fault` hold the same payloads as their source, sensitive ones included. Provision them with the **same broker ACLs and retention** as the topic they shadow; never let the park topics pool into a broadly-readable "everything" lane that widens who can read those payloads. And since `Exception.Data` is copied into the parked record, handler authors should never attach a secret (token, credential, patient identifier) to it.

### Topology

Kafka topics are infrastructure: the bus sends no request to create them. Create the topics of a set of contracts with [JorgeCostaMacia.Bus.Kafka.Admin](https://www.nuget.org/packages/JorgeCostaMacia.Bus.Kafka.Admin/): a console program in the contracts repository, which their CI/CD runs before the services deploy, declares each topic with its partitions and its park topics, and creates the missing ones. Both sides run with `AllowAutoCreateTopics` `true`, so when the broker allows it (`auto.create.topics.enable`), a topic that nobody created — a park topic of a topic declared without `park` included — is born on first use with the **broker's own defaults** (partitions, replication, min-ISR). A broker that does not auto-create topics, or a service user without the permission to create them, needs every topic created before use, the park topics included. Each consumer runs one sequential loop on its topic, and scaling out is running more app instances — the consumer group rebalances the partitions across them (incrementally, through the `CooperativeSticky` default). Retention and every other topic setting are managed broker-side, with your own tooling.

## Guarantees & the consumer contract

Delivery is **at-least-once and unordered** by design, not by accident of tuning — the points below are the contract every consuming service must hold to. They are not tuning knobs to relax: reading them before writing a handler is the difference between a correct consumer and a subtly broken one.

- **At-least-once — handlers must be idempotent.** The same message can arrive more than once: a retry re-produces a copy of the message, and the consumer stores the offset after the handler and commits it in the background every `AutoCommitIntervalMs` (5 s), so a crash or a rebalance before that commit replays the deliveries since the last commit. A handler must therefore tolerate reprocessing the same message with **no duplicated side effect** — deduplicate by the message id, or make the write naturally idempotent (upsert on a domain key, guard on the current state) so a second delivery is a no-op.
- **No per-entity ordering.** Messages are produced with a **null Kafka key** — a uniform spread across the topic's partitions, chosen on purpose to keep any one partition from becoming a hot spot — so no order is guaranteed across partitions, nor across the instances of a scaled-out group. Never assume the order two messages arrive in: reconcile against a version the data carries, applied only when newer, so a stale or reprocessed message can never overwrite a newer state. `AggregateOccurredAt`, the instant the event occurred, can serve as that version; a consumer whose data carries one of its own can compare that instead. A causal chain stays ordered on its own — a follow-up message is only produced once its cause has been handled — so this bites only messages that are genuinely concurrent.
- **Messages must be small — use the claim-check pattern.** The size cap is the standard **1 MB**, and an oversized message is rejected at produce time. Messages carry structured domain data, not payloads — a text invoice PDF is ~5–80 KB in Base64, comfortably within the cap, but a scan, a high-resolution image or any file is not. Store large blobs externally (blob storage, the database) and send a small reference — the *claim-check* — in the message; the consumer fetches the blob only if it needs it. The bus is a data channel, not a file transfer.
- **Batch `Send`/`Publish` is not atomic.** A batch is produced concurrently, message by message; if one fails the others may already be on their topics, and because the delivery that triggered the batch is then retried, the **whole batch is re-produced** on redelivery — so some of its messages are sent more than once. This is the at-least-once model showing through, not a defect: it is exactly why the first point holds — consumers must be idempotent.
- **A delivery that neither lane can park is not redelivered.** When the error lane and the `.fault` park both fail (for example, the brokers are unreachable for the whole delivery timeout), the delivery is not acked, but Kafka has no per-message nack: the next delivery on its partition commits past it. The bus logs `FaultParkFailed` or `FaultHandlerFailed` with the topic, partition and offset to the log pipeline, which does not depend on the broker: alert on it, and re-produce the message from the topic while the topic retains it. A shutdown does not cut the error lane short: its requeue or park finishes and the delivery is acked (see [Shutdown](#shutdown)).

## Wire format

Message bodies are JSON serialized with .NET's Web defaults — **camelCase** property names, case-insensitive reads. The envelope travels in **`jcm-`-prefixed headers** (`jcm-message-id`, `jcm-retry-count`, …), hyphenated like the header conventions of HTTP and AMQP; dictionary keys in bodies are user data and travel untouched. On Kafka the header values stay **raw bytes**, since its header API is natively binary; the typed materialization (GUID, `int`, date) happens at the reading boundary on the incoming delivery.

The header values are bytes: the four ids (`jcm-message-id`, `jcm-conversation-id`, `jcm-aggregate-id`, `jcm-aggregate-correlation-id`) are the 16 bytes of `Guid.ToByteArray()`, and every other header is UTF-8 text — the dates in ISO round-trip form, `jcm-retry-count` in invariant digits, `jcm-aggregate-consumers` as a comma-separated list. A tool that reads or writes the envelope must use the same encoding. The bodies parked to `.error` / `.fault` show the headers as text, with the ids as GUIDs and a header without a value as an empty text.

## Logging

Log messages are fixed, low-cardinality grouping keys; every variable detail — topic, group id, body, the decoded envelope headers, the `BusDescription` outcome expansion — travels as structured properties through Serilog's `LogContext`. Wire `.Enrich.FromLogContext()` into the host's Serilog pipeline (the usual default) so those properties reach the sinks. The Kafka client's own logs (`KafkaError`, `KafkaLog`, `KafkaStatistics`) go to the `JorgeCostaMacia.Bus.Kafka.Client` category, so they can be filtered apart from the bus's.

## Requirements

The **.NET 10** or **.NET 11** SDK.

Brings [JorgeCostaMacia.Bus](https://www.nuget.org/packages/JorgeCostaMacia.Bus/) (the transport-agnostic contracts) transitively, plus [Confluent.Kafka](https://www.nuget.org/packages/Confluent.Kafka/), [JorgeCostaMacia.DDD.DomainEvent](https://www.nuget.org/packages/JorgeCostaMacia.DDD.DomainEvent/) (the base the messages build on) and [Serilog](https://www.nuget.org/packages/Serilog/) (the log context).

## About

`JorgeCostaMacia.Bus.Kafka` is part of **[bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet)** — the Kafka transport of [JorgeCostaMacia.Bus](https://github.com/JorgeCostaMacia/bus-dotnet) over Confluent.Kafka, with its Quartz-backed delayed retry, health checks and topic provisioning; it releases on its own, so a patch here republishes neither the contracts nor the other transport.

- **Repository:** [github.com/JorgeCostaMacia/bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet)
- **Issues & requests:** [open an issue](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues)
- **Contributing:** [CONTRIBUTING.md](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/blob/main/CONTRIBUTING.md)
- **Security:** [report a vulnerability](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/security/advisories/new)

**Author:** Jorge Costa Maciá

- [LinkedIn](https://www.linkedin.com/in/jorge-costa-macia-842817164/)
- [GitHub](https://github.com/JorgeCostaMacia/)
- [Bitbucket](https://bitbucket.org/jorgecostamacia/)
