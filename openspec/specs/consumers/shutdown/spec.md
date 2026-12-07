# consumers/shutdown Specification

## Purpose

Say how a consumer stops, so that a stop finishes the work in progress and loses no delivery.

## Requirements

### Requirement: The stop ends the consume, not the handling
`StoppingAsync` and `StopAsync` SHALL end the consume only. The delivery in progress SHALL keep a token that is not cancelled, finish its handling and its park, and be stored before the consumer is closed. The handler's token SHALL be cancelled only when the host's shutdown timeout runs out, and that delivery SHALL then not be stored.

#### Scenario: A handler in progress when the host stops
- GIVEN a handler that runs when `StopAsync` is called, WHEN the handler finishes after the stop began, THEN its token was never cancelled, offset 10 is stored, and then the consumer is closed and disposed

#### Scenario: A park in progress when the host stops
- GIVEN a `.fault` park that runs when the host stops, WHEN the park finishes, THEN its token was not cancelled and offset 10 is stored

#### Scenario: The shutdown timeout runs out
- GIVEN a handler that never finishes, WHEN `StopAsync` is called with a cancelled token, THEN the handler's token is cancelled, nothing is stored, the consumer is not disposed, and the warning `StopCanceled` is logged

### Requirement: No new handling after the stop began
A delivery that the consume hands out after the stop began SHALL not reach its handler and SHALL not be stored, so that the next owner of the partition consumes it.

#### Scenario: A delivery handed out as the stop begins
- GIVEN a consumer whose `StoppingAsync` is called while the consume hands out offset 10, WHEN the consume returns, THEN the handler does not run and offset 10 is not stored

### Requirement: Each consumer has a thread of its own
Each consumer loop SHALL run on a background thread of its own named `kafka-consumer-{topic}`, not on a thread of the pool.

#### Scenario: The thread of a handler
- GIVEN a handler of the topic `orders`, WHEN a delivery reaches it, THEN the handler starts on the thread `kafka-consumer-orders`

### Requirement: A worker that never started disposes its consumer
When the host disposes a worker whose `StartAsync` never ran, the worker SHALL dispose its consumer, and it SHALL not start after that. The dispose of a worker that started SHALL not touch its consumer: its stop disposes it, or leaves it to a loop that is still running.

#### Scenario: Another service fails to start
- GIVEN a worker whose `StartAsync` never ran, WHEN the host disposes it, THEN its consumer is disposed and a later `StartAsync` does not consume

#### Scenario: A worker that stopped
- GIVEN a worker that started and stopped, WHEN the host disposes it, THEN its consumer is disposed once
