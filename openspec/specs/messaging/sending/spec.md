# messaging/sending Specification

## Purpose

Say what `Send` and `Publish` do with their token, their batches, their headers and a disposed producer, so that a caller knows what a result means.

## Requirements

### Requirement: The token is honored only before the enqueue
`Send` and `Publish` SHALL honor their token only before the message is handed to the client. Once the client holds the message, the task SHALL report the broker's answer, whatever the token says. A batch SHALL check its token once, before its first message.

#### Scenario: A token cancelled before the send
- GIVEN a cancelled token, WHEN `Send` is called, THEN the task is cancelled and nothing is produced

#### Scenario: A token cancelled after the enqueue
- GIVEN a send whose message the client holds, WHEN its token is cancelled before the broker answers, THEN the task completes when the broker acks the message

#### Scenario: A batch whose token is cancelled in the middle
- GIVEN a batch of `orders` and `payments` whose token is cancelled after the first message, WHEN it is sent, THEN both messages are produced

### Requirement: A disposed producer fails the send
A send after the producer is disposed SHALL fail with `ObjectDisposedException`. The dispose SHALL wait for the operations that use the client, flush the client for up to 5 seconds, then fail every send whose answer has not arrived with `ObjectDisposedException`, and dispose the client only after that.

#### Scenario: A send after the host is disposed
- GIVEN a bus resolved before its host was disposed, WHEN `Send` is called, THEN it fails with `ObjectDisposedException` and the process goes on

#### Scenario: A send without an answer at the dispose
- GIVEN a send whose broker has not answered, WHEN the producer is disposed, THEN the send fails with `ObjectDisposedException` after the flush

#### Scenario: A flush in progress at the dispose
- GIVEN a flush that is still running, WHEN the producer is disposed, THEN the client is disposed only after the flush ends, and a flush after the dispose does nothing

### Requirement: The envelope of a sent message
`jcm-message-type` SHALL hold the message type's `Type.ToString()`. A message sent from a handler SHALL not carry the `jcm-error-*` headers of the delivery that it continues.

#### Scenario: A message sent from a handler of a failed delivery
- GIVEN a delivery with `jcm-error-type` and `jcm-error-message`, WHEN its handler publishes an event, THEN the event has no `jcm-error-*` header
