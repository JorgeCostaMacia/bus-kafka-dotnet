# consumers/error-parking Specification

## Purpose

Say what the retries and the `.error` park carry, so that a field that the consumer does not know is not lost on the way.

## Requirements

### Requirement: Retries and parks keep the bytes that arrived
A requeue, a scheduled retry and the `message` of the `.error` record SHALL carry the message as it arrived on the topic, not the message serialized again by the consumer.

#### Scenario: A requeue
- GIVEN a delivery whose body is `{"name":"pepe","extra":{"kept":true}}` and a handler that fails with a ladder of `00:00`, WHEN the error handler runs, THEN the requeued body is exactly those bytes

#### Scenario: A scheduled retry
- GIVEN the same delivery and a ladder of 5 minutes, WHEN the error handler runs, THEN the scheduled body is exactly those bytes

#### Scenario: The `.error` record
- GIVEN the same delivery and no ladder, WHEN the error handler parks it, THEN the record's `message.extra.kept` is `true` and its `error.message` is the failure's message

### Requirement: The failure headers
The `jcm-error-type` header SHALL hold the exception type's `Type.ToString()`, and `jcm-error-message` SHALL be cut at 1024 characters, with `…[truncated, {length} chars]` at its end. A second failure of the same delivery SHALL replace the `jcm-error-*` headers, with one value for each.

#### Scenario: A long message
- GIVEN a failure whose message has 5000 characters, WHEN it is stamped, THEN `jcm-error-message` is its first 1024 characters followed by `…[truncated, 5000 chars]`

#### Scenario: A second failure
- GIVEN a delivery stamped with `InvalidOperationException("first")`, WHEN it is stamped with `ArgumentException("second")`, THEN it has one `jcm-error-message`, `second`, and one `jcm-error-type`, `System.ArgumentException`
