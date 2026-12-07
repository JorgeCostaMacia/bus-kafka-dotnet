## ADDED Requirements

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

## MODIFIED Requirements

### Requirement: Logging through the program's logger
`AdminContext.ProvisionTopics(configuration, logger, admin)` SHALL report the run only through the `ILogger` that the program passes, with a fixed message per event and the event's data as properties of the log context, as the transport logs. The package SHALL write nothing to the standard output or the standard error by itself.

#### Scenario: A run logs through the given logger
- GIVEN a program that passes an `ILogger<Program>` and declares `shop.v1.orders.place.command`, WHEN it calls `AdminContext.ProvisionTopics(configuration, logger, admin)`, THEN every log of the run reaches that logger, and nothing is written to the standard output or the standard error
