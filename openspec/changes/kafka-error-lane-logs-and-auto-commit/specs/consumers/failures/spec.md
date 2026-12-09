## ADDED Requirements

### Requirement: A retry logs the failure under the name of its lane
When the error lane requeues or schedules a delivery for a retry, the bus SHALL log the failure at Warning as `HandlerFailed` for a command and as `SubscriberFailed` for an event: the same names that a parked delivery of that lane logs at Error.

#### Scenario: A command requeued at once
- GIVEN a command whose handler throws and a retry ladder whose first rung is 0 seconds, WHEN the delivery fails, THEN the bus logs `HandlerFailed` at Warning and requeues the command

#### Scenario: An event requeued at once
- GIVEN an event whose subscriber throws and a retry ladder whose first rung is 0 seconds, WHEN the delivery fails, THEN the bus logs `SubscriberFailed` at Warning, does not log `HandlerFailed`, and requeues the event

#### Scenario: An event scheduled for later
- GIVEN an event whose subscriber throws and a retry ladder whose first rung is 30 seconds, WHEN the delivery fails, THEN the bus logs `SubscriberFailed` at Warning, does not log `HandlerFailed`, and schedules the retry

### Requirement: A broken error lane logs ErrorHandlerFailed
When the error lane itself fails for a reason that a retry cannot fix and hands the delivery to the fault handler, the bus SHALL log `ErrorHandlerFailed` at Error with the failure of the lane, for a command and for an event.

#### Scenario: The command lane breaks
- GIVEN a command delivery with no retry count header whose handler throws, WHEN the error lane takes it, THEN the bus logs `ErrorHandlerFailed` at Error, does not log `HandlerFailed` at Error, and hands the delivery to the fault handler

#### Scenario: The event lane breaks
- GIVEN an event delivery with no retry count header whose subscriber throws, WHEN the error lane takes it, THEN the bus logs `ErrorHandlerFailed` at Error, does not log `SubscriberFailed` at Error, and hands the delivery to the fault handler
