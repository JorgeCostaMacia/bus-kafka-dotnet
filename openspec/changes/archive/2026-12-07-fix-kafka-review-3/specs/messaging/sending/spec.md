## Purpose

Say what `Send` and `Publish` do with their token, their batches, their headers and a disposed producer, so that a caller knows what a result means.

## MODIFIED Requirements

### Requirement: A disposed producer fails the send
A send after the producer is disposed SHALL fail with `ObjectDisposedException`. The dispose SHALL wait for the operations that use the client, flush the client for up to 5 seconds, then fail every send whose answer has not arrived with `ObjectDisposedException`, and dispose the client only after that.

#### Scenario: A send after the host is disposed
- GIVEN a bus resolved before its host was disposed, WHEN `Send` is called, THEN it fails with `ObjectDisposedException` and the process goes on

#### Scenario: A send without an answer at the dispose
- GIVEN a send whose broker has not answered, WHEN the producer is disposed, THEN the send fails with `ObjectDisposedException` after the flush

#### Scenario: A flush in progress at the dispose
- GIVEN a flush that is still running, WHEN the producer is disposed, THEN the client is disposed only after the flush ends, and a flush after the dispose does nothing
