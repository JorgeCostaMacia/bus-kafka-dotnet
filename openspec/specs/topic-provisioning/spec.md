# topic-provisioning Specification

## Purpose

Create the Kafka topics of a set of contracts from one place, a console program that the contracts' CI/CD runs before the services deploy, so that no service instance creates topics when it starts.

## Requirements

### Requirement: Topic declaration
The `JorgeCostaMacia.Bus.Kafka.Admin` package SHALL let a program declare each topic with `TopicConfigurator.AddCommand<TCommand>(topic, partitions)` or `TopicConfigurator.AddEvent<TEvent>(topic, partitions)`, where the type is a Kafka `Command` or `Event` of `JorgeCostaMacia.Bus.Kafka`, as in the producer map, and `partitions` defaults to `-1` (the broker's default count).

#### Scenario: A declared topic is provisioned with its partitions
- GIVEN a program that declares `AddCommand<PlaceOrder>("shop.v1.orders.place.command", 4)`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the topic `shop.v1.orders.place.command` is provisioned with 4 partitions

#### Scenario: A topic declared twice
- GIVEN a program that declares `shop.v1.orders.place.command` twice, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output names `shop.v1.orders.place.command` as declared twice, and no request reaches the broker

### Requirement: Configuration sources
`AdminContext.ProvisionTopics(args, topics)` SHALL read the `Bus:Admin` section from the same sources and in the same order as a .NET host: `appsettings.json`, `appsettings.{DOTNET_ENVIRONMENT}.json`, the environment variables and the command-line arguments, where a later source overrides an earlier one.

#### Scenario: An environment variable overrides appsettings
- GIVEN `appsettings.json` with `Bus:Admin:SaslPassword` `"placeholder"` and the environment variable `Bus__Admin__SaslPassword` `"secret"`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it connects with the password `secret`

#### Scenario: A required value is missing
- GIVEN no source sets `Bus:Admin:SaslPassword`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output names `Bus:Admin:SaslPassword`, and no request reaches the broker

### Requirement: Connection defaults
`Bus:Admin` SHALL require `BootstrapServers`, `SaslUsername` and `SaslPassword`, and SHALL use `SecurityProtocol` `SaslSsl`, `SaslMechanism` `ScramSha512` and `TopicsBatchSize` `25` when they are not set.

#### Scenario: Only the required values are set
- GIVEN `Bus:Admin` sets only `BootstrapServers`, `SaslUsername` and `SaslPassword`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it connects over `SASL_SSL` with `SCRAM-SHA-512`

### Requirement: Missing topics are created
`AdminContext.ProvisionTopics` SHALL create each declared topic that does not exist, with its declared partition count and the broker's default replication factor, and SHALL write one line for it.

#### Scenario: A new topic
- GIVEN the broker has no topic `shop.v1.orders.place.command` and the program declares it with 4 partitions, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has the topic with 4 partitions, the output has the line `created shop.v1.orders.place.command (4 partitions)`, and it returns `0`

#### Scenario: A new topic with the broker's default count
- GIVEN the broker has no topic `shop.v1.orders.placed.event`, its `num.partitions` is `1`, and the program declares the topic with partitions `-1`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has the topic with 1 partition

#### Scenario: Topics are created in batches
- GIVEN 60 declared topics that do not exist and `Bus:Admin:TopicsBatchSize` `25`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it sends 3 create requests, of 25, 25 and 10 topics

### Requirement: Existing topics are left as they are
`AdminContext.ProvisionTopics` SHALL not change a declared topic that already exists, and SHALL write one line for it.

#### Scenario: An existing topic with the declared count
- GIVEN the broker has `shop.v1.orders.place.command` with 4 partitions and the program declares it with 4, WHEN it calls `AdminContext.ProvisionTopics`, THEN the output has the line `exists shop.v1.orders.place.command (4 partitions)` and it returns `0`

#### Scenario: An existing topic with another count
- GIVEN the broker has `shop.v1.orders.place.command` with 8 partitions and the program declares it with 4, WHEN it calls `AdminContext.ProvisionTopics`, THEN the topic keeps 8 partitions, the output has the warning line `exists shop.v1.orders.place.command (8 partitions, declared 4)`, and it returns `0`

#### Scenario: An existing topic declared with the broker's default
- GIVEN the broker has `shop.v1.orders.placed.event` with 8 partitions and the program declares it with partitions `-1`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the output has the line `exists shop.v1.orders.placed.event (8 partitions)` with no warning

### Requirement: Failures
`AdminContext.ProvisionTopics` SHALL write one line for each topic that it cannot create, SHALL go on with the other topics, and SHALL return `1` when at least one topic failed or the broker could not be reached.

#### Scenario: One topic fails
- GIVEN 3 declared topics that do not exist, and the broker rejects `shop.v1.orders.cancel.command`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the other 2 topics are created, the output has a line that starts with `failed shop.v1.orders.cancel.command:` and gives the broker's reason, and it returns `1`

#### Scenario: The broker is unreachable
- GIVEN `Bus:Admin:BootstrapServers` points to a host where no broker listens, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the output says that the broker could not be reached and it returns `1`

### Requirement: Summary
`AdminContext.ProvisionTopics` SHALL end its output with one summary line that counts the created, existing and failed topics.

#### Scenario: A mixed run
- GIVEN 2 declared topics that do not exist and 5 that exist, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the last line of the output is `2 created, 5 existed, 0 failed`

### Requirement: Dry run
With the argument `--dry-run`, `AdminContext.ProvisionTopics` SHALL read the existing topics and report what it would do, without creating a topic.

#### Scenario: A dry run with a new topic
- GIVEN the broker has no topic `shop.v1.orders.place.command` and the program declares it with 4 partitions, WHEN it calls `AdminContext.ProvisionTopics` with `--dry-run`, THEN the broker still has no such topic, the output has the line `would create shop.v1.orders.place.command (4 partitions)`, the last line is `1 would be created, 0 existed, 0 failed`, and it returns `0`

### Requirement: Park topics are not created
`AdminContext.ProvisionTopics` SHALL create only the declared topics, never their `.error` and `.fault` park topics, so that a park topic exists only after a delivery was parked to it.

#### Scenario: A declared topic and its park topics
- GIVEN the program declares `shop.v1.orders.place.command`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has no topic `shop.v1.orders.place.command.error` and no topic `shop.v1.orders.place.command.fault`

### Requirement: Services do not create topics
The `JorgeCostaMacia.Bus.Kafka` transport SHALL not create topics: `AddBusContext` SHALL have no `admin` parameter, and a service SHALL start without a `Bus:Admin` section.

#### Scenario: A service starts
- GIVEN a service registered with `AddBusContext(configuration, producer, consumer)` and no `Bus:Admin` section, WHEN it starts, THEN it sends no create-topics request to the broker and its consumers subscribe as before
