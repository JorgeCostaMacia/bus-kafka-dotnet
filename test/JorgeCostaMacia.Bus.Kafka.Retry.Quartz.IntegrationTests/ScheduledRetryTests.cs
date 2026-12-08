using System.Collections.Immutable;
using JorgeCostaMacia.Bus.Kafka.Domain;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Quartz;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.IntegrationTests;

/// <summary>
/// End-to-end proof of the Quartz-on-Postgres delayed-retry path against real ephemeral Kafka and
/// Postgres containers: a command whose handler fails its first delivery is parked by the bus's error
/// handler as a durable Quartz job in the Postgres store; the job's trigger fires at the scheduled
/// time, the retry job re-produces the message to its topic, and the consumer group re-reads it and
/// redelivers to the handler, which succeeds. Exercises the whole fail → schedule → persist → fire →
/// produce-back → re-read → redeliver path over the two containers, and checks that the retry comes
/// back once and that its job is then deleted from the store.
/// <para>
/// A second test publishes one event to two subscriber groups that both fail the first delivery: each
/// group parks its own retry job (the job key carries the group), so each group gets its own retry and
/// no park replaces the other.
/// </para>
/// </summary>
[Trait("Category", "Integration")]
public sealed class ScheduledRetryTests : IClassFixture<RetryQuartzFixture>
{
    private const string Topic = "retry-quartz-integration-tests";
    private const string GroupId = "retry-quartz-integration-tests.handler";
    private const string FanoutTopic = "retry-quartz-fanout-integration-tests";
    private const string FirstGroupId = "retry-quartz-fanout-integration-tests.first";
    private const string SecondGroupId = "retry-quartz-fanout-integration-tests.second";

    // A short, positive first interval: the error handler parks the retry with scheduledAt = now + this,
    // so the trigger's first fire lands a few seconds out — the CI-feasible slice of the ladder, never
    // the five-minute repetitions that only apply once the first fire keeps failing.
    private static readonly TimeSpan _retryInterval = TimeSpan.FromSeconds(4);

    // The wait after the retries came back and their jobs were deleted: long enough for an extra
    // redelivery (a second produce of the same retry) to reach the handler if there were one.
    private static readonly TimeSpan _settle = TimeSpan.FromSeconds(5);

    private readonly RetryQuartzFixture _fixture;

    /// <summary>Takes the shared broker + store fixture.</summary>
    /// <param name="fixture">The running Kafka and Postgres containers.</param>
    public ScheduledRetryTests(RetryQuartzFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>A failed delivery is parked as a durable Quartz job in Postgres, redelivered once when its trigger
    /// fires, and its job is then deleted.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_ToAHandlerThatFailsOnceWithATimedRetryStep_ParksItInPostgresAndRedeliversIt()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        RetryProbe probe = new RetryProbe();

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            _fixture.BuildConfiguration(),
            producer => producer.AddCommand<RetryCommand>(Topic),
            consumer => consumer.AddCommandHandler<RetryCommand, RetryCommandHandler>(
                GroupId,
                retryIntervals: ImmutableList.Create(_retryInterval)));
        AddQuartzStore(builder);

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            const string payload = "hello-scheduled-retry";

            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();
                await bus.Send(new RetryCommand(payload), cancellationToken);
            }

            bool observedParkedJob = await ObserveParkedJob(
                Topic,
                () => probe.Invocations >= 2,
                cancellationToken);

            // Kafka needs a wider window than RabbitMQ: the topic auto-creates on first produce, the
            // consumer group must join and be assigned the partition, and the produce-back re-enters the
            // same topic for the group to re-read — all slower than an in-broker requeue.
            Task completed = await Task.WhenAny(
                probe.Redelivered,
                Task.Delay(TimeSpan.FromSeconds(90), cancellationToken));
            Assert.True(
                completed == probe.Redelivered,
                "The scheduled retry was not redelivered to the handler within 90 seconds.");

            // The retry came back: the durable job was persisted to the real Postgres store and fired.
            Assert.True(
                observedParkedJob,
                "The retry was never observed parked as a durable job in the Postgres store.");

            // The redelivery took the scheduled delay — not an instant requeue — which is what proves it
            // travelled through the timed Quartz trigger and its Postgres store rather than the bus's
            // own 00:00 produce-back-to-topic: a failed schedule would have redelivered in milliseconds.
            Assert.True(
                probe.BetweenFirstAndSecond >= TimeSpan.FromSeconds(2.5),
                $"The retry arrived after {probe.BetweenFirstAndSecond.TotalSeconds:0.00}s; "
                + $"the scheduled delay was {_retryInterval.TotalSeconds:0}s.");

            // The job that produced the retry deletes itself, and the retry is produced once: after a
            // settle, the handler ran exactly twice (the original and the one retry) and no job is left.
            bool deleted = await WaitForNoParkedJob(Topic, cancellationToken);
            await Task.Delay(_settle, cancellationToken);

            Assert.True(deleted, "The retry job was not deleted from the Postgres store after it produced the retry.");
            Assert.Equal(2, probe.Invocations);
            Assert.Equal(0, await _fixture.CountParkedJobs(Topic, cancellationToken));
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>One event that two subscriber groups both fail is retried for each group: each group parks its own
    /// Quartz job, and each gets its own retry once.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Publish_ToTwoSubscriberGroupsThatBothFailOnce_RedeliversTheRetryToEachGroup()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        RetryFanoutProbe probe = new RetryFanoutProbe();

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            _fixture.BuildConfiguration(),
            producer => producer.AddEvent<RetryEvent>(FanoutTopic),
            consumer => consumer
                .AddEventSubscriber<RetryEvent, FirstRetrySubscriber>(
                    FirstGroupId,
                    retryIntervals: ImmutableList.Create(_retryInterval))
                .AddEventSubscriber<RetryEvent, SecondRetrySubscriber>(
                    SecondGroupId,
                    retryIntervals: ImmutableList.Create(_retryInterval)));
        AddQuartzStore(builder);

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();
                await bus.Publish(new RetryEvent("hello-scheduled-retry-fanout"), cancellationToken);
            }

            // Each group fails the same delivery and parks its own retry. If the two parks shared one
            // job key, the second park would replace the first and one group would lose its retry.
            Task both = Task.WhenAll(probe.First.Redelivered, probe.Second.Redelivered);
            Task completed = await Task.WhenAny(both, Task.Delay(TimeSpan.FromSeconds(90), cancellationToken));
            Assert.True(
                completed == both,
                "Not every group got its scheduled retry within 90 seconds: "
                + $"the first group ran {probe.First.Invocations} time(s), the second {probe.Second.Invocations}.");

            // Each retry took the scheduled delay, so each came through its own timed Quartz trigger.
            Assert.True(
                probe.First.BetweenFirstAndSecond >= TimeSpan.FromSeconds(2.5),
                $"The first group's retry arrived after {probe.First.BetweenFirstAndSecond.TotalSeconds:0.00}s.");
            Assert.True(
                probe.Second.BetweenFirstAndSecond >= TimeSpan.FromSeconds(2.5),
                $"The second group's retry arrived after {probe.Second.BetweenFirstAndSecond.TotalSeconds:0.00}s.");

            // Each retry is targeted to its own group, so the other group filters it out: after a settle,
            // each group ran exactly twice, and both jobs deleted themselves.
            bool deleted = await WaitForNoParkedJob(FanoutTopic, cancellationToken);
            await Task.Delay(_settle, cancellationToken);

            Assert.True(deleted, "The retry jobs were not deleted from the Postgres store after the retries.");
            Assert.Equal(2, probe.First.Invocations);
            Assert.Equal(2, probe.Second.Invocations);
            Assert.Equal(0, await _fixture.CountParkedJobs(FanoutTopic, cancellationToken));
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>Adds the Quartz scheduler on the fixture's Postgres store and the bus's Quartz retry context.</summary>
    /// <param name="builder">The host builder of the test.</param>
    private void AddQuartzStore(HostApplicationBuilder builder)
    {
        builder.Services.AddQuartz(quartz => quartz.UsePersistentStore(store =>
        {
            store.UsePostgres(_fixture.PostgresConnectionString);
            store.ConfigureStore(options => options.StoreJobDataAsStrings = true);
            store.ProvisionSchema();
            store.UseSystemTextJsonSerializer();
        }));
        builder.Services.AddQuartzHostedService(options => options.WaitForJobsToComplete = true);
        builder.Services.AddRetryContext();
    }

    /// <summary>
    /// Polls the Quartz store until a failed delivery of <paramref name="topic"/> shows up as a durable
    /// job — the retry parked in Postgres — or the handler has already been redelivered, or the parked
    /// window elapses.
    /// </summary>
    /// <param name="topic">The topic whose retries are looked for (the job group).</param>
    /// <param name="redelivered">Whether the retry already came back, so its job may already be gone.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>Whether a parked job was seen.</returns>
    private async Task<bool> ObserveParkedJob(
        string topic,
        Func<bool> redelivered,
        CancellationToken cancellationToken
    )
    {
        DateTime deadline = DateTime.UtcNow.Add(TimeSpan.FromSeconds(30));

        while (DateTime.UtcNow < deadline && !redelivered())
        {
            if (await _fixture.CountParkedJobs(topic, cancellationToken) > 0)
            {
                return true;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(150), cancellationToken);
        }

        return false;
    }

    /// <summary>Polls the Quartz store until no job of <paramref name="topic"/> is left, or the window
    /// elapses.</summary>
    /// <param name="topic">The topic whose retries are looked for (the job group).</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>Whether the store holds no job of the topic.</returns>
    private async Task<bool> WaitForNoParkedJob(
        string topic,
        CancellationToken cancellationToken
    )
    {
        DateTime deadline = DateTime.UtcNow.Add(TimeSpan.FromSeconds(30));

        while (await _fixture.CountParkedJobs(topic, cancellationToken) > 0)
        {
            if (DateTime.UtcNow > deadline)
            {
                return false;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(150), cancellationToken);
        }

        return true;
    }
}
