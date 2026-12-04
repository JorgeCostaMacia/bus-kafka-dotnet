# Changelog

Every released version, newest first. Each entry starts with what a consumer of these packages has to do, when there is something, then lists every change that reaches them. Changes to the docs, CI, tests or build alone are not listed. Up to 5.2.1, an entry listed only what to act on, and versions with nothing to act on were not listed.

## [6.0.0](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v5.2.1...v6.0.0) (2026-12-04)


### ⚠ BREAKING CHANGES

* `JorgeCostaMacia.Bus.Kafka.Retry.Quartz` is built on Quartz 4.9, which adds two required columns to `fired_triggers`: a 4.9 node refuses to start without them. Run Quartz's `database/migrations/4.9/add_fired_trigger_occurrence_postgres.sql` on every store before the first node on this version starts, while the old nodes are still up, and then roll the nodes; a store with the execution history on (quartz-dotnet's `WithPostgresDefaults`) also needs `add_trigger_status_postgres.sql` and `add_execution_due_delay_origin_postgres.sql`. A store already migrated for quartz-dotnet 10.5 or bus-rabbitmq-dotnet 6.0 needs nothing more. Check the behaviour changes of Quartz 4.8 and 4.9 in its migration guide.

### Added

* target .NET 11 as well as .NET 10, on Quartz 4.9 ([#2](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues/2)) ([30f0ae7](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/30f0ae7333385263d2b2d826ac768d898d5fede8))

## 5.2.0

The consumer prefetches less by default: `QueuedMaxMessagesKbytes` is 2048 (it was 8192) and `QueuedMinMessages` 1000 (it was 5000), so a service with hundreds of consumers holds far less memory through a reload or a start with a backlog. A service that runs few consumers at high throughput sets them back in `Bus:Consumer`. The client's internal log message `Kafka log.` is `KafkaLog`.

## 5.1.0

The log messages are PascalCase event names, each the old text without its spaces and its final dot (`Subscriber failed.` is `SubscriberFailed`, `Partitions assigned.` is `PartitionsAssigned`): a query, a dashboard or an alert on the old text needs the new one. `.Retry.Quartz` is built on Quartz 4.7, which validates `triggers.fixed_delay` on start: run Quartz's `database/migrations/4.7/add_trigger_fixed_delay` on every store before the first 4.7 node starts its scheduler.

## 5.0.0

The three packages continue here from bus-net with the same ids, in a major because `Event` now implements the `IDomainEvent` of `JorgeCostaMacia.DDD.DomainEvent` 11.0.0 (ddd-dotnet). Bump them together with that package and `JorgeCostaMacia.Bus` 4.5.0 (bus-dotnet), and rename `JorgeCostaMacia.DomainEvent` to `JorgeCostaMacia.DDD.DomainEvent` in your `using`s. The RabbitMQ transport left for bus-rabbitmq-dotnet, which releases on its own.
