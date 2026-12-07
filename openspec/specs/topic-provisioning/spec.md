# topic-provisioning Specification

## Purpose

Create the Kafka topics of a set of contracts from one place, a console program that a person runs by hand or with Docker, or that the contracts' CI/CD runs before the services deploy, so that no service instance creates topics when it starts.

## Requirements

### Requirement: Topic declaration
The Admin package SHALL let a program declare each topic with `AddCommand<TCommand>(topic, partitions, park)` or `AddEvent<TEvent>(topic, partitions, park)` of `AdminConfigurator`, with a Kafka `Command` or `Event` type. `partitions` is `-1` (the broker's default) or `1` to `100000`; `park` adds the `.error` and `.fault` topics. A declaration with an invalid name, a partition count out of range, or a name declared twice, park topics included, SHALL fail the run before it connects.

#### Scenario: A declared topic is provisioned with its partitions
- GIVEN a program that declares `AddCommand<PlaceOrder>("shop.v1.orders.place.command", 4, park: false)`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the topic `shop.v1.orders.place.command` is provisioned with 4 partitions

#### Scenario: A topic declared twice
- GIVEN a program that declares `shop.v1.orders.place.command` twice, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output names `shop.v1.orders.place.command` as declared twice, and no request reaches the broker

#### Scenario: A partition count out of range
- GIVEN a program that declares `shop.v1.orders.cancel.command` with `-2` partitions, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output is `failed: 'shop.v1.orders.cancel.command' declares -2 partitions; use -1 or 1 to 100000.`, and no request reaches the broker

#### Scenario: A blank name
- GIVEN a program that declares a topic with a blank name, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output is `failed: A topic to create has a blank name.`, and no request reaches the broker

#### Scenario: A name with a character that Kafka does not allow
- GIVEN a program that declares `orders/placed`, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output is `failed: 'orders/placed' is not a valid topic name; use ASCII letters, digits, '.', '_' and '-'.`, and no request reaches the broker

#### Scenario: A name too long for its park topics
- GIVEN a program that declares a name of 244 characters with `park` `true`, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1` and no request reaches the broker; the same name with `park` `false` is accepted

### Requirement: Connection defaults
`Bus:Admin` SHALL require `BootstrapServers`, `SaslUsername` and `SaslPassword`, and SHALL use `SecurityProtocol` `SaslSsl`, `SaslMechanism` `ScramSha512` and `TopicsBatchSize` `25` when they are not set.

#### Scenario: Only the required values are set
- GIVEN `Bus:Admin` sets only `BootstrapServers`, `SaslUsername` and `SaslPassword`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it connects over `SASL_SSL` with `SCRAM-SHA-512`

### Requirement: Missing topics are created
`AdminContext.ProvisionTopics` SHALL create each declared topic that does not exist, with its declared partition count and the broker's default replication factor, and SHALL write one line for it with the partition count and the replication factor that the broker gave it.

#### Scenario: A new topic
- GIVEN the broker has no topic `shop.v1.orders.place.command` and the program declares it with 4 partitions, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has the topic with 4 partitions, the output has the line `created shop.v1.orders.place.command (4 partitions, replication 1)` on a broker whose default replication factor is `1`, and it returns `0`

#### Scenario: A new topic with the broker's default count
- GIVEN the broker has no topic `shop.v1.orders.placed.event`, its `num.partitions` is `1`, and the program declares the topic with partitions `-1`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the broker has the topic with 1 partition

#### Scenario: Topics are created in batches
- GIVEN 60 declared topics that do not exist and `Bus:Admin:TopicsBatchSize` `25`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it sends 3 create requests, of 25, 25 and 10 topics

### Requirement: Existing topics are left as they are
`AdminContext.ProvisionTopics` SHALL not change a declared topic that already exists, and SHALL write one line for it with its partition count and its replication factor.

#### Scenario: An existing topic with the declared count
- GIVEN the broker has `shop.v1.orders.place.command` with 4 partitions and replication factor 3, and the program declares it with 4, WHEN it calls `AdminContext.ProvisionTopics`, THEN the output has the line `exists shop.v1.orders.place.command (4 partitions, replication 3)` and it returns `0`

#### Scenario: An existing topic with another count
- GIVEN the broker has `shop.v1.orders.place.command` with 8 partitions and replication factor 3, and the program declares it with 4, WHEN it calls `AdminContext.ProvisionTopics`, THEN the topic keeps 8 partitions, the output has the warning line `exists shop.v1.orders.place.command (8 partitions, replication 3, declared 4)`, and it returns `0`

#### Scenario: An existing topic declared with the broker's default
- GIVEN the broker has `shop.v1.orders.placed.event` with 8 partitions and replication factor 3, and the program declares it with partitions `-1`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the output has the line `exists shop.v1.orders.placed.event (8 partitions, replication 3)` with no warning

### Requirement: Failures
`AdminContext.ProvisionTopics` SHALL write one line for each topic that it cannot create, SHALL go on with the other topics, and SHALL return `1` when at least one topic failed or the broker could not be reached. Every failure SHALL be a line of the output and exit code `1`, never an unhandled exception, also when the client fails with an exception that is not a Kafka error, and the client's own log lines SHALL not reach the standard error.

#### Scenario: One topic fails
- GIVEN 3 declared topics that do not exist, and the broker rejects `shop.v1.orders.cancel.command`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the other 2 topics are created, the output has a line that starts with `failed shop.v1.orders.cancel.command:` and gives the broker's reason, and it returns `1`

#### Scenario: The broker is unreachable
- GIVEN `Bus:Admin:BootstrapServers` points to a host where no broker listens, WHEN the program calls `AdminContext.ProvisionTopics`, THEN after the 30-second read timeout the output says that the broker could not be reached, with the client's last error as the reason, and it returns `1`

#### Scenario: The broker rejects the credentials
- GIVEN `Bus:Admin:SaslPassword` is wrong, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it does not wait for the read timeout: the output says that the broker rejected the credentials and it returns `1`

#### Scenario: The read fails without a Kafka error
- GIVEN the client fails the read of the topics with `InvalidOperationException("boom")`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the only output line is `failed: the topics could not be read: boom` and it returns `1`

### Requirement: Summary
`AdminContext.ProvisionTopics` SHALL end its output with one summary line that counts the created, existing and failed topics.

#### Scenario: A mixed run
- GIVEN 2 declared topics that do not exist and 5 that exist, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the last line of the output is `2 created, 5 existed, 0 failed`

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
`AdminContext.ProvisionTopics` SHALL write a warning line for each declared topic whose replication factor is `1` on a cluster of more than one broker, and the warning SHALL not change the exit code.

#### Scenario: Replication 1 on three brokers
- GIVEN a cluster of 3 brokers whose topics have replication factor 1, and the program declares `shop.v1.orders.place.command`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the output has the line `warning shop.v1.orders.place.command: replication factor 1 on a cluster of 3 brokers` and it returns `0`

#### Scenario: Replication that fits the cluster
- GIVEN a cluster of 1 broker with replication factor 1, or of 3 brokers with replication factor 3, WHEN the program calls `AdminContext.ProvisionTopics`, THEN the output has no warning line

### Requirement: Configuration from the program
`AdminContext.ProvisionTopics(configuration, admin)` SHALL read the `Bus:Admin` section only from the `IConfiguration` that the program passes, as `AddBusContext(configuration, ...)` reads `Bus:Producer` and `Bus:Consumer`. The package SHALL read no file, environment variable or command-line argument by itself.

#### Scenario: The program's configuration sets the connection
- GIVEN a configuration with `Bus:Admin:BootstrapServers`, `Bus:Admin:SaslUsername` and `Bus:Admin:SaslPassword` `"secret"`, WHEN the program calls `AdminContext.ProvisionTopics(configuration, admin)`, THEN it connects with the password `secret`

#### Scenario: A required value is missing
- GIVEN a configuration that does not set `Bus:Admin:SaslPassword`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output names `Bus:Admin:SaslPassword`, and no request reaches the broker

#### Scenario: An appsettings.json that the program did not pass
- GIVEN an `appsettings.json` with a complete `Bus:Admin` section in the program's folder, and an empty configuration passed to `AdminContext.ProvisionTopics`, WHEN the program calls it, THEN it returns `1`, the output names `Bus:Admin`, and no request reaches the broker
