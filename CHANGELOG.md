# Changelog

Every released version, newest first. Each entry starts with what a consumer of these packages has to do, when there is something, then lists every change that reaches them. Changes to the docs, CI, tests or build alone are not listed. Up to 5.2.1, an entry listed only what to act on, and versions with nothing to act on were not listed.

## [11.0.0](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v10.0.0...v11.0.0) (2026-12-09)


### ⚠ BREAKING CHANGES

* **deps:** JorgeCostaMacia.Bus.Kafka now needs JorgeCostaMacia.DDD.DomainEvent 13.0.2 or later. Its API is the same as in 12.x. If your project references JorgeCostaMacia.DDD.DomainEvent 12.x directly, raise it to 13.0.2, or the restore fails with NU1605 (package downgrade). The other JorgeCostaMacia.DDD.* packages can stay on 12.x, but 13.x changes the range of the date and UUID value objects: read the ddd-dotnet 13.0.0 notes before you raise them.

### Fixed

* **deps:** require JorgeCostaMacia.DDD.DomainEvent 13.0.2, and bump JorgeCostaMacia.Bus, Serilog and Microsoft.Extensions.* ([#25](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues/25)) ([cc3e96a](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/cc3e96ae722a798f081d1c956c167982d649fb50))

## [10.0.0](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v9.0.1...v10.0.0) (2026-12-09)


### ⚠ BREAKING CHANGES

* always commit the stored offsets and remove the EnableAutoCommit setting
* log a subscriber's retry as SubscriberFailed and a broken error lane as ErrorHandlerFailed

### Added

* always commit the stored offsets and remove the EnableAutoCommit setting ([c07849d](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/c07849d3800c7a71afc3e434741fc41a50d85eab))
* log a subscriber's retry as SubscriberFailed and a broken error lane as ErrorHandlerFailed ([e84cafb](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/e84cafba062cc2d5a8fb1c6928bf15ad0f4db632))

## [9.0.1](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v9.0.0...v9.0.1) (2026-12-09)


### Fixed

* correct the package docs on offsets, health and deduplication ([2bf93b2](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/2bf93b2495ba7443060bf0f342324b210a4b3827))

## [9.0.0](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v8.0.1...v9.0.0) (2026-12-07)


### ⚠ BREAKING CHANGES

* `AdminContext.ProvisionTopics` takes the program's configuration and logger: `ProvisionTopics(builder.Configuration, logger, admin => ...)` replaces `ProvisionTopics(args, topics => ...)`, and the package no longer reads `appsettings.json`, the environment or the arguments by itself. `TopicConfigurator` is renamed `AdminConfigurator`, in `JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure`. The run logs events through the given `ILogger` in place of lines on the standard output: `created` is `TopicCreated`, `exists` is `TopicExists` or `TopicPartitionsDiffer`, `warning` is `TopicReplicationLow`, `failed <topic>` is `TopicFailed`, `failed:` is `ProvisionFailed`, and the summary is `ProvisionCompleted`; the console must enrich `FromLogContext` to see their data. A `null` argument throws `ArgumentNullException`. The package no longer references `Microsoft.Extensions.Hosting`: the console references it.

### Added

* let the Admin package take the program's configuration and logger ([#13](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues/13)) ([7d0fcec](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/7d0fcec4862b16f16447169de97ae01134095001))

## [8.0.1](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v8.0.0...v8.0.1) (2026-12-07)


### Fixed

* park a cut record when the broker refuses it as too large ([#11](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues/11)) ([489f9bd](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/489f9bd63d51c8aa515f452e687295f21984b3fa))

## [8.0.0](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v7.0.0...v8.0.0) (2026-12-07)


### ⚠ BREAKING CHANGES

* The `.error` record parks the JSON that arrived. Duplicate registrations and a second `AddBusContext` throw. The consumers run with `AllowAutoCreateTopics` `false`, and the producer with `LingerMs` `5`. The health check starts not up. The type headers use `Type.ToString()`. A transient park failure seeks back instead of going to `.fault`. The Send token is honored only before the enqueue. The package needs JorgeCostaMacia.Bus 5.1.0 and JorgeCostaMacia.DDD 12. The `ScheduleFailed` description changed, and `DeliveryRewound` is new. The Admin line format changed.

### Fixed

* rewind unparked deliveries, a stop that finishes its work ([#9](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/issues/9)) ([5352362](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/535236211fa95c89031f2c4bcea422b42cabe592))

## [7.0.0](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/compare/v6.0.0...v7.0.0) (2026-12-04)


### ⚠ BREAKING CHANGES

* `AddBusContext` has no `admin` parameter, and the bus creates no topics at startup. The topic map moved from `AdminConfigurator` in `JorgeCostaMacia.Bus.Kafka.Infrastructure.Admin` to `TopicConfigurator` in the new `JorgeCostaMacia.Bus.Kafka.Admin` package (namespace `JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics`), where `AddCommand` and `AddEvent` take the required `partitions` and `park` (`park: true` also creates the `.error` and `.fault` topics). Declare the topics in a console project of the contracts repository and run `AdminContext.ProvisionTopics` from its CI/CD before the services deploy; then remove the `admin` lambda and the `Bus:Admin` section from the services. The `TopicsEnsured` log message is gone.
* log the client error as KafkaError, like the other messages

### Added

* create the topics from the contracts' CI/CD with a new JorgeCostaMacia.Bus.Kafka.Admin package ([944ed64](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/944ed642fd8ec580d0a37a10d6a0d583b77eeb61))


### Changed

* halve the consumer queue defaults to 500 messages and 1 MB ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))


### Fixed

* assign the consumer loop before it starts, so a stop during its first delivery cancels it ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* dispose the consumer when its close fails ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* exit with a failure code when a fatal error stops the application ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* fault the returned task, not throw, when a message cannot be produced ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* finish the requeue or park of a failed delivery at shutdown and ack it, not park it to .fault or produce it twice ([f5d9447](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/f5d94479412de9279082144cd2c70fd4c85b2c6f))
* key each scheduled retry by its consumer group, so the subscribers of one event do not overwrite each other ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* log the client error as KafkaError, like the other messages ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* name the fault handler in the ProduceFailed and ScheduleFailed log descriptions ([f5d9447](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/f5d94479412de9279082144cd2c70fd4c85b2c6f))
* probe the cluster while the health check is down, so it recovers without traffic ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* read a header without a value as empty text in every lane ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* run one execution of a retry job at a time, and finish its produce at shutdown ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))
* skip a header with a blank key in the logs, so it does not stop the consume loop ([f5d9447](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/f5d94479412de9279082144cd2c70fd4c85b2c6f))
* skip the bus's offset store when EnableAutoOffsetStore is true, so it logs no false StoreFailed ([f5d9447](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/f5d94479412de9279082144cd2c70fd4c85b2c6f))
* stop every consumer at once at shutdown, before the producer stops ([f5d9447](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/f5d94479412de9279082144cd2c70fd4c85b2c6f))
* subscribe each consumer only once it holds its startup slot ([fc470b8](https://github.com/JorgeCostaMacia/bus-kafka-dotnet/commit/fc470b8da234f57f0877e17dedbd138b9cf8e16c))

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
