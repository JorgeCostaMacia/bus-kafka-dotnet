# topic-provisioning Specification

## Purpose

Create the Kafka topics of a set of contracts from one place, a console program that a person runs by hand or with Docker, or that the contracts' CI/CD runs before the services deploy, so that no service instance creates topics when it starts.

## Requirements

### Requirement: Topic declaration
The Admin package SHALL let a program declare each topic with `AddCommand<TCommand>(topic, partitions, park)` or `AddEvent<TEvent>(topic, partitions, park)` of `AdminConfigurator`, with a Kafka `Command` or `Event` type. `partitions` is `-1` (the broker's default) or `1` to `100000`; `park` adds the `.error` and `.fault` topics. A declaration with an invalid name, a partition count out of range, or a name declared twice, park topics included, SHALL fail the run before it connects.

#### Scenario: A declared topic is provisioned with its partitions
- GIVEN a program that declares `AddCommand<PlaceOrder>("shop.v1.orders.place.command", 4, park: false)`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the topic `shop.v1.orders.place.command` is provisioned with 4 partitions

#### Scenario: A topic declared twice
- GIVEN a program that declares `shop.v1.orders.place.command` twice, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the `Reason` of the `ProvisionFailed` error log names `shop.v1.orders.place.command` as declared twice, and no request reaches the broker

#### Scenario: A partition count out of range
- GIVEN a program that declares `shop.v1.orders.cancel.command` with `-2` partitions, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the only log is `ProvisionFailed` with the `Reason` `'shop.v1.orders.cancel.command' declares -2 partitions; use -1 or 1 to 100000.`, and no request reaches the broker

#### Scenario: A blank name
- GIVEN a program that declares a topic with a blank name, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the only log is `ProvisionFailed` with the `Reason` `A topic to create has a blank name.`, and no request reaches the broker

#### Scenario: A name with a character that Kafka does not allow
- GIVEN a program that declares `orders/placed`, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the only log is `ProvisionFailed` with the `Reason` `'orders/placed' is not a valid topic name; use ASCII letters, digits, '.', '_' and '-'.`, and no request reaches the broker

#### Scenario: A name too long for its park topics
- GIVEN a program that declares a name of 244 characters with `park` `true`, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1` and no request reaches the broker; the same name with `park` `false` is accepted

### Requirement: Connection defaults
`Bus:Admin` SHALL require `BootstrapServers`, `SaslUsername` and `SaslPassword`, and SHALL use `SecurityProtocol` `SaslSsl`, `SaslMechanism` `ScramSha512` and `TopicsBatchSize` `25` when they are not set.

#### Scenario: Only the required values are set
- GIVEN `Bus:Admin` sets only `BootstrapServers`, `SaslUsername` and `SaslPassword`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it connects over `SASL_SSL` with `SCRAM-SHA-512`

### Requirement: Missing topics are created
`AdminContext.ProvisionTopics` SHALL create each declared topic that does not exist, with its declared partition count and the broker's default replication factor, and SHALL log `TopicCreated` at `Information` for it, with `Topic`, and the `Partitions` and `ReplicationFactor` that the broker gave it.

#### Scenario: A new topic
- GIVEN the broker has no topic `shop.v1.orders.place.command` and the program declares it with 4 partitions, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has the topic with 4 partitions, the logger has `TopicCreated` with `Topic` `shop.v1.orders.place.command`, `Partitions` `4` and `ReplicationFactor` `1` on a broker whose default replication factor is `1`, and it returns `0`

#### Scenario: A new topic with the broker's default count
- GIVEN the broker has no topic `shop.v1.orders.placed.event`, its `num.partitions` is `1`, and the program declares the topic with partitions `-1`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has the topic with 1 partition

#### Scenario: Topics are created in batches
- GIVEN 60 declared topics that do not exist and `Bus:Admin:TopicsBatchSize` `25`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it sends 3 create requests, of 25, 25 and 10 topics

### Requirement: Existing topics are left as they are
`AdminContext.ProvisionTopics` SHALL not change a declared topic that already exists, and SHALL log `TopicExists` at `Information` for it, with `Topic`, `Partitions` and `ReplicationFactor`. When a declared count is not `-1` and differs from the topic's count, it SHALL log `TopicPartitionsDiffer` at `Warning` instead, with `Topic`, `Partitions`, `ReplicationFactor` and `DeclaredPartitions`.

#### Scenario: An existing topic with the declared count
- GIVEN the broker has `shop.v1.orders.place.command` with 4 partitions and replication factor 3, and the program declares it with 4, WHEN it calls `AdminContext.ProvisionTopics`, THEN the logger has `TopicExists` with `Topic` `shop.v1.orders.place.command`, `Partitions` `4` and `ReplicationFactor` `3`, and it returns `0`

#### Scenario: An existing topic with another count
- GIVEN the broker has `shop.v1.orders.place.command` with 8 partitions and replication factor 3, and the program declares it with 4, WHEN it calls `AdminContext.ProvisionTopics`, THEN the topic keeps 8 partitions, the logger has the warning `TopicPartitionsDiffer` with `Partitions` `8` and `DeclaredPartitions` `4`, and it returns `0`

#### Scenario: An existing topic declared with the broker's default
- GIVEN the broker has `shop.v1.orders.placed.event` with 8 partitions and replication factor 3, and the program declares it with partitions `-1`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the logger has `TopicExists` with `Partitions` `8`, and no `TopicPartitionsDiffer`

### Requirement: Failures
`AdminContext.ProvisionTopics` SHALL log `TopicFailed` at `Error`, with `Topic` and `Reason`, for each topic that it cannot create, SHALL go on with the other topics, and SHALL return `1` when at least one topic failed or the broker could not be reached. Every other failure SHALL be one `ProvisionFailed` log at `Error`, with `Reason`, and exit code `1`, never an unhandled exception, also when the client fails with an exception that is not a Kafka error.

#### Scenario: One topic fails
- GIVEN 3 declared topics that do not exist, and the broker rejects `shop.v1.orders.cancel.command`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the other 2 topics are created, the logger has `TopicFailed` with `Topic` `shop.v1.orders.cancel.command` and the broker's reason as `Reason`, and it returns `1`

#### Scenario: The broker is unreachable
- GIVEN `Bus:Admin:BootstrapServers` points to a host where no broker listens, WHEN the program calls `AdminContext.ProvisionTopics`, THEN after the 30-second read timeout the logger has `ProvisionFailed` with a `Reason` that says that the broker could not be reached, with the client's last error, and it returns `1`

#### Scenario: The broker rejects the credentials
- GIVEN `Bus:Admin:SaslPassword` is wrong, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it does not wait for the read timeout: the logger has `ProvisionFailed` with a `Reason` that says that the broker rejected the credentials, and it returns `1`

#### Scenario: The read fails without a Kafka error
- GIVEN the client fails the read of the topics with `InvalidOperationException("boom")`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the only log is `ProvisionFailed` with the `Reason` `the topics could not be read: boom`, and it returns `1`

### Requirement: Summary
`AdminContext.ProvisionTopics` SHALL end a run that reached the broker with one `ProvisionCompleted` log, with `Created`, `Existed` and `Failed`, at `Information` when no topic failed and at `Warning` when one did.

#### Scenario: A mixed run
- GIVEN 2 declared topics that do not exist and 5 that exist, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the last log is `ProvisionCompleted` at `Information` with `Created` `2`, `Existed` `5` and `Failed` `0`

### Requirement: Park topics
`AdminContext.ProvisionTopics` SHALL create the `.error` and `.fault` park topics of a topic declared with `park` `true`, with the broker's default partition count, so that a service that parks a delivery needs no permission to create topics. It SHALL create no park topic for a topic declared with `park` `false`.

#### Scenario: A topic declared with park
- GIVEN the program declares `shop.v1.orders.place.command` with 4 partitions and `park` `true`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has `shop.v1.orders.place.command` with 4 partitions, and `shop.v1.orders.place.command.error` and `shop.v1.orders.place.command.fault` with the broker's default count

#### Scenario: A topic declared without park
- GIVEN the program declares `shop.v1.orders.place.command` with `park` `false`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has no topic `shop.v1.orders.place.command.error` and no topic `shop.v1.orders.place.command.fault`

### Requirement: Services do not create topics
The `JorgeCostaMacia.Bus.Kafka` transport SHALL not create topics: `AddBusContext` SHALL have no `admin` parameter, and a service SHALL start without a `Bus:Admin` section.

#### Scenario: A service starts
- GIVEN a service registered with `AddBusContext(configuration, producer, consumer)` and no `Bus:Admin` section, WHEN it starts, THEN it sends no create-topics request to the broker and its consumers subscribe as before

### Requirement: Topic names
A topic name SHALL be valid only when it is not blank, has only ASCII letters, digits, `.`, `_` and `-`, is not `.` or `..`, and has at most 249 characters, or 243 when `park` is `true`.

#### Scenario: A valid name
- GIVEN a program that declares `shop.v1.orders.place.command` with `park` `true`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the name is accepted

#### Scenario: A name of two dots
- GIVEN a program that declares `..`, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1` and no request reaches the broker

### Requirement: Replication warning
`AdminContext.ProvisionTopics` SHALL log `TopicReplicationLow` at `Warning`, with `Topic`, `ReplicationFactor` and `Brokers`, for each declared topic whose replication factor is `1` on a cluster of more than one broker, and the warning SHALL not change the exit code.

#### Scenario: Replication 1 on three brokers
- GIVEN a cluster of 3 brokers whose topics have replication factor 1, and the program declares `shop.v1.orders.place.command`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the logger has `TopicReplicationLow` with `Topic` `shop.v1.orders.place.command`, `ReplicationFactor` `1` and `Brokers` `3`, and it returns `0`

#### Scenario: Replication that fits the cluster
- GIVEN a cluster of 1 broker with replication factor 1, or of 3 brokers with replication factor 3, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the logger has no `TopicReplicationLow`

### Requirement: Configuration from the program
`AdminContext.ProvisionTopics(configuration, logger, admin)` SHALL read the `Bus:Admin` section only from the `IConfiguration` that the program passes, as `AddBusContext(configuration, ...)` reads `Bus:Producer` and `Bus:Consumer`. The package SHALL read no file, environment variable or command-line argument by itself.

#### Scenario: The program's configuration sets the connection
- GIVEN a configuration with `Bus:Admin:BootstrapServers`, `Bus:Admin:SaslUsername` and `Bus:Admin:SaslPassword` `"secret"`, WHEN the program calls `AdminContext.ProvisionTopics(configuration, logger, admin)`, THEN it connects with the password `secret`

#### Scenario: A required value is missing
- GIVEN a configuration that does not set `Bus:Admin:SaslPassword`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the `Reason` of the `ProvisionFailed` log names `Bus:Admin:SaslPassword`, and no request reaches the broker

#### Scenario: An appsettings.json that the program did not pass
- GIVEN an `appsettings.json` with a complete `Bus:Admin` section in the program's folder, and an empty configuration passed to `AdminContext.ProvisionTopics`, WHEN the program calls it, THEN it returns `1`, the `Reason` of the `ProvisionFailed` log names `Bus:Admin`, and no request reaches the broker

### Requirement: Logging through the program's logger
`AdminContext.ProvisionTopics(configuration, logger, admin)` SHALL report the run only through the `ILogger` that the program passes, with a fixed message per event and the event's data as properties of the log context, as the transport logs. The package SHALL write nothing to the standard output or the standard error by itself.

#### Scenario: A run logs through the given logger
- GIVEN a program that passes an `ILogger<Program>` and declares `shop.v1.orders.place.command`, WHEN it calls `AdminContext.ProvisionTopics(configuration, logger, admin)`, THEN every log of the run reaches that logger, and nothing is written to the standard output or the standard error

### Requirement: Values the run does not know
A log of the run SHALL leave out a value that the run does not know, and SHALL never carry the declared `-1` as a count. `TopicCreated` SHALL have no `ReplicationFactor` when the read after the creation does not find the topic yet, and then no `Partitions` either when the declared count is `-1`. `TopicExists` SHALL have `Topic` only when another run created the topic between the read and the create.

#### Scenario: A created topic that the read does not find yet
- GIVEN the program declares `shop.v1.orders.place.command` with 4 partitions and `park` `true`, and the reads after the creation do not list the new topics, WHEN it calls `AdminContext.ProvisionTopics`, THEN the logger has `TopicCreated` for `shop.v1.orders.place.command` with `Partitions` `4` and no `ReplicationFactor`, and for `shop.v1.orders.place.command.error` with neither, and it returns `0`

#### Scenario: A topic that another run created first
- GIVEN the broker answers the create of `shop.v1.orders.place.command` with `TopicAlreadyExists`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the logger has `TopicExists` with `Topic` `shop.v1.orders.place.command` and no `Partitions` or `ReplicationFactor`, and it returns `0`

### Requirement: Null arguments
A `null` configuration, logger or map SHALL be an error of the program, not a failure of the run: `AdminContext.ProvisionTopics` SHALL throw `ArgumentNullException` for it, and SHALL log nothing.

#### Scenario: A null map
- GIVEN a program that passes `null` as the map, WHEN it calls `AdminContext.ProvisionTopics(configuration, logger, null)`, THEN it throws `ArgumentNullException` for `admin`, and the logger has no log

### Requirement: Kafka client messages
The package SHALL log the Kafka client's own messages as `KafkaLog` at `Debug`, with `KafkaName`, `KafkaLevel`, `KafkaFacility` and `KafkaMessage`, and only when the logger logs `Debug`.

#### Scenario: A client message with Debug on
- GIVEN a logger that logs `Debug`, WHEN the Kafka client logs an error message, THEN the logger has `KafkaLog` at `Debug` with `KafkaLevel` `Error`

#### Scenario: A client message with Debug off
- GIVEN a logger whose minimum level is `Information`, WHEN the Kafka client logs a message, THEN the logger receives no `KafkaLog`
