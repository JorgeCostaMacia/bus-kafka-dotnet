## MODIFIED Requirements

### Requirement: Client defaults
The consumers SHALL run with `AllowAutoCreateTopics` `false` and the producer with `AllowAutoCreateTopics` `true` and `LingerMs` `5`. A `GroupInstanceId` of `""` SHALL turn static membership off. The consumers SHALL always run with `EnableAutoCommit` `true`: the bus stores each offset after the delivery is handled or parked and never commits by itself, so the configuration has no setting for it.

#### Scenario: Only the required values are set
- GIVEN `Bus:Producer` and `Bus:Consumer` with only `BootstrapServers`, `SaslUsername` and `SaslPassword`, WHEN the bus builds its clients, THEN the consumer config has `AllowAutoCreateTopics` `false` and `EnableAutoCommit` `true`, and the producer config has `AllowAutoCreateTopics` `true` and `LingerMs` `5`

#### Scenario: Static membership turned off
- GIVEN `Bus:Consumer:GroupInstanceId` `""`, WHEN the bus builds a consumer, THEN its config has no `GroupInstanceId`

#### Scenario: Auto commit cannot be turned off
- GIVEN `Bus:Consumer:EnableAutoCommit` `false` in the configuration, WHEN the bus builds a consumer, THEN its config has `EnableAutoCommit` `true`
