# connection/health Specification

## Purpose

Say what the Kafka bus health check reports, so that a readiness probe sends traffic only to an instance that reaches the brokers.

## Requirements

### Requirement: The bus starts not up
The health check SHALL report healthy only after a produce was acked or a probe of the cluster was answered. Before that, and after the client reported every broker down, it SHALL report the registration's failure status. While the bus is not up, each check SHALL probe the cluster, and an answer SHALL make it healthy. A consumed delivery SHALL not make it healthy.

#### Scenario: The first check, with a broker that answers
- GIVEN a bus with no traffic and a broker that answers, WHEN the first check runs, THEN it probes once and reports `Healthy`

#### Scenario: The first check, with no broker
- GIVEN a bus whose bootstrap is `127.0.0.1:1`, WHEN the first check runs, THEN it reports `Unhealthy` with `The bus has not reached the Kafka brokers yet.`

#### Scenario: Every broker down after a reach
- GIVEN a bus that reached the brokers, then reported every broker down, and a probe with no answer, WHEN the check runs, THEN it reports `Unhealthy` with `All Kafka brokers are unreachable.` and `changedAt` in its data
