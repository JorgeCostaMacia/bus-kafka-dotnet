# configuration/defaults Specification

## Purpose

Say which client settings the bus uses when the configuration does not set them, and what its configuration and its client logs show.

## Requirements

### Requirement: Client defaults
The consumers SHALL run with `AllowAutoCreateTopics` `false` and the producer with `AllowAutoCreateTopics` `true` and `LingerMs` `5`. A `GroupInstanceId` of `""` SHALL turn static membership off. The consumers SHALL always run with `EnableAutoCommit` `true`: the bus stores each offset after the delivery is handled or parked and never commits by itself, so the configuration has no setting for it.

#### Scenario: Only the required values are set
- GIVEN `Bus:Producer` and `Bus:Consumer` with only `BootstrapServers`, `SaslUsername` and `SaslPassword`, WHEN the bus builds its clients, THEN the consumer config has `AllowAutoCreateTopics` `false` and `EnableAutoCommit` `true`, and the producer config has `AllowAutoCreateTopics` `true` and `LingerMs` `5`

#### Scenario: Static membership turned off
- GIVEN `Bus:Consumer:GroupInstanceId` `""`, WHEN the bus builds a consumer, THEN its config has no `GroupInstanceId`

#### Scenario: Auto commit cannot be turned off
- GIVEN `Bus:Consumer:EnableAutoCommit` `false` in the configuration, WHEN the bus builds a consumer, THEN its config has `EnableAutoCommit` `true`

### Requirement: The password is not printed
The `ToString` of the producer, consumer and admin configurations SHALL show `SaslPassword = ***` and never the password.

#### Scenario: A configuration printed
- GIVEN a consumer configuration with `SaslPassword` `s3cr3t`, WHEN it is printed, THEN the text has `SaslPassword = ***` and not `s3cr3t`

### Requirement: Connection failures are warnings
A client log of the `FAIL` facility SHALL be logged at Warning at most.

#### Scenario: A refused connection
- GIVEN a client log of the `FAIL` facility at level Error, WHEN the bus logs it, THEN it is logged at Warning
