# consumers/failures Specification

## Purpose

Say what a consumer does with a delivery that its handler failed or that no lane could park, so that no delivery is committed past while no lane holds it.

## Requirements

### Requirement: A delivery that no lane takes is consumed again
A consumer SHALL not store the offset of a delivery that neither its error lane nor its `.fault` park took. It SHALL seek back to the delivery's offset and consume it again after a backoff that starts at 1 second, doubles at each rewind in a row up to 30 seconds, and starts again after a stored offset. The deliveries behind it on the partition SHALL wait.

#### Scenario: Both lanes fail, then the lane comes back
- GIVEN a handler that fails, an error lane whose produce is rejected for good, and a `.fault` park that is rejected once, WHEN offset 10 is consumed, THEN the consumer seeks back to offset 10, logs `FaultParkFailed`, consumes offset 10 again, and stores offset 10 only once a lane took it

#### Scenario: The seek fails
- GIVEN a delivery at offset 10 that no lane takes and a seek that fails because the partition was revoked, WHEN the consumer rewinds it, THEN it logs `SeekFailed`, does not store offset 10, and goes on with offset 11

### Requirement: A transient failure of the error lane is not a fault
When the error lane fails for a reason that a retry can fix — the brokers do not answer, a produce times out, the producer is disposed, or the retry scheduler fails — the consumer SHALL rewind the delivery and SHALL not park it to `.fault`. A failure that a retry does not fix, such as a message too large for the topic, SHALL still escalate to the `.fault` park.

#### Scenario: The broker does not answer the requeue
- GIVEN a handler that fails with a ladder of `00:00`, and a requeue that fails once with `Local_Transport`, WHEN offset 10 is consumed, THEN nothing is produced to `{topic}.fault`, the delivery is consumed again, requeued to `{topic}` and stored

#### Scenario: The scheduler fails
- GIVEN a handler that fails with a ladder of 5 minutes and a retry scheduler that throws, WHEN the error handler runs, THEN its result is `Transient` and nothing is produced

#### Scenario: A message too large for the topic
- GIVEN a handler that fails, and a requeue that fails with `MsgSizeTooLarge`, WHEN the error handler runs, THEN its result is `Unhandled` and the consumer parks the delivery to `{topic}.fault`
