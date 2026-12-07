# consumers/failures Specification

## Purpose

Say what a consumer does with a delivery that its handler failed or that no lane could park, so that no delivery is committed past while no lane holds it.

## Requirements

### Requirement: A delivery that no lane takes is consumed again
A consumer SHALL not store the offset of a delivery that neither its error lane nor its `.fault` park took. It SHALL seek back to the delivery's offset and consume it again after a backoff that starts at 1 second, doubles at each rewind in a row of the same partition up to 30 seconds, and starts again after an offset of that partition is stored. The deliveries behind it on the partition SHALL wait.

#### Scenario: Both lanes fail, then the lane comes back
- GIVEN a handler that fails, an error lane whose produce is rejected for good, and a `.fault` park that is rejected once, WHEN offset 10 is consumed, THEN the consumer seeks back to offset 10, logs `FaultParkFailed`, consumes offset 10 again, and stores offset 10 only once a lane took it

#### Scenario: The seek fails
- GIVEN a delivery at offset 10 that no lane takes and a seek that fails because the partition was revoked, WHEN the consumer rewinds it, THEN it logs `SeekFailed`, does not store offset 10, and goes on with offset 11

#### Scenario: Two partitions rewind
- GIVEN partition 0 rewound three times in a row, WHEN partition 1 rewinds for the first time, THEN partition 1 waits 1 second, and a stored offset of partition 1 does not reset the backoff of partition 0

### Requirement: A transient failure of the error lane is not a fault
When the error lane fails for a reason that a retry can fix — the brokers do not answer, a produce times out, the producer is disposed, or the retry scheduler fails — the consumer SHALL rewind the delivery and SHALL not park it to `.fault`. A failure that a retry does not fix, such as a requeue too large for the topic, SHALL still escalate to the `.fault` park.

#### Scenario: The broker does not answer the requeue
- GIVEN a handler that fails with a ladder of `00:00`, and a requeue that fails once with `Local_Transport`, WHEN offset 10 is consumed, THEN nothing is produced to `{topic}.fault`, the delivery is consumed again, requeued to `{topic}` and stored

#### Scenario: The scheduler fails
- GIVEN a handler that fails with a ladder of 5 minutes and a retry scheduler that throws, WHEN the error handler runs, THEN its result is `Transient` and nothing is produced

#### Scenario: A message too large for the topic
- GIVEN a handler that fails, and a requeue that fails with `MsgSizeTooLarge`, WHEN the error handler runs, THEN its result is `Unhandled` and the consumer parks the delivery to `{topic}.fault`

### Requirement: A park record too large for the broker is parked cut
When the broker refuses an `.error` or `.fault` record with `MsgSizeTooLarge`, the handler SHALL produce the record again to the same topic, cut, and SHALL log the warning `ParkRecordCut`. The topic, partition, offset, group and headers SHALL be kept. When the cut record is refused too, the park SHALL fail as before.

#### Scenario: A body near the cap
- GIVEN a command of about 1 MB whose handler fails and a ladder with no rung, WHEN the `.error` record is refused as too large, THEN `{topic}.error` holds a record whose `message` is the text of the command cut with `[truncated, N bytes]`, the bus logs `ParkRecordCut`, and the next delivery of the partition is handled

#### Scenario: A huge exception message
- GIVEN a small command whose handler throws an exception with a message of 2,000,000 characters, WHEN the `.error` record is refused as too large, THEN `{topic}.error` holds a record whose `message` is the JSON of the command and whose `error.message` ends with `[truncated, 2000000 bytes]`

#### Scenario: The cut record is refused too
- GIVEN an `.error` record that the broker refuses as too large every time, WHEN the error handler parks it, THEN its result is `Unhandled`

### Requirement: The limits of a cut park record
A cut message longer than 65,536 characters SHALL become its first 65,536 characters followed by `[truncated, N bytes]`, where `N` is the UTF-8 length of the whole message; a shorter message of an `.error` record SHALL stay the JSON that arrived. The failure's message SHALL be cut at 4,096 characters, its stack trace at 16,384 and its source at 1,024, with the same marker, and a data value whose JSON is longer than 1,024 bytes SHALL become the marker, through every inner failure.

#### Scenario: A fault record too large
- GIVEN a malformed body of 65,541 characters and a `.fault` record that the broker refuses once as too large, WHEN the fault handler runs, THEN its result is `Parked` and the parked `message` is the first 65,536 characters followed by `[truncated, 65541 bytes]`
