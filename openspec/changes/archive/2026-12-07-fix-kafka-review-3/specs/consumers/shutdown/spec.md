## Purpose

Say how a consumer stops, so that a stop finishes the work in progress and loses no delivery.

## ADDED Requirements

### Requirement: A worker that never started disposes its consumer
When the host disposes a worker whose `StartAsync` never ran, the worker SHALL dispose its consumer, and it SHALL not start after that. The dispose of a worker that started SHALL not touch its consumer: its stop disposes it, or leaves it to a loop that is still running.

#### Scenario: Another service fails to start
- GIVEN a worker whose `StartAsync` never ran, WHEN the host disposes it, THEN its consumer is disposed and a later `StartAsync` does not consume

#### Scenario: A worker that stopped
- GIVEN a worker that started and stopped, WHEN the host disposes it, THEN its consumer is disposed once
