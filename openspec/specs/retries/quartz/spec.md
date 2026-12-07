# retries/quartz Specification

## Purpose

Say how a delayed retry of `JorgeCostaMacia.Bus.Kafka.Retry.Quartz` runs, so that a retry is produced once and a missing scheduler fails at startup.

## Requirements

### Requirement: A retry is produced once
A retry job SHALL declare no Quartz retry (`[RetryPolicy(0)]`), its trigger SHALL misfire with `NowWithExistingCount`, and a delete that fails after a successful produce SHALL unschedule all the job's triggers.

#### Scenario: The delete fails
- GIVEN a retry job whose store refuses the delete, WHEN its produce succeeds, THEN the job throws a `JobExecutionException` with `UnscheduleAllTriggers` `true` and the message is produced once

#### Scenario: A scheduled retry
- GIVEN a failed delivery with a 5-minute retry, WHEN it is scheduled, THEN its trigger's misfire instruction is `NowWithExistingCount` and its retry policy allows 0 attempts

### Requirement: Quartz is required at startup
`AddRetryContext` SHALL fail the host start when the application did not register Quartz.

#### Scenario: No Quartz
- GIVEN a service with `AddRetryContext` and no `AddQuartz`, WHEN the host resolves its hosted services, THEN it throws `InvalidOperationException` whose message names `AddQuartz`
