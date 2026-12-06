# messaging/registration Specification

## Purpose

Say which registrations of the bus are accepted, so that a wiring mistake fails at startup and not in production traffic.

## Requirements

### Requirement: Duplicate registrations fail at startup
`AddBusContext` SHALL throw `InvalidOperationException` when the same handler is registered twice for a message, when a command gets a second handler, when a group id is used twice, or when `AddBusContext` is called a second time. An event SHALL accept many subscribers, each with its own group id.

#### Scenario: A group id used twice
- GIVEN a command handler and an event subscriber both on `orders.handler`, WHEN `AddBusContext` runs, THEN it throws `Consumer group id 'orders.handler' is already registered; give each handler its own group id.`

#### Scenario: A second handler of a command
- GIVEN two handlers of `PlaceOrder` on two group ids, WHEN `AddBusContext` runs, THEN it throws, and the message ends with `already has a handler; a command has one handler.`

#### Scenario: Two subscribers of an event
- GIVEN two subscribers of `OrderPlaced` on two group ids, WHEN `AddBusContext` runs, THEN both are registered

#### Scenario: A second AddBusContext
- GIVEN a service collection with the bus registered, WHEN `AddBusContext` is called again, THEN it throws `AddBusContext is already called; register the bus once.`
