using System.Collections.Specialized;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Infrastructure;
using Quartz;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Tests;

public sealed class RetrySchedulerTests
{
    private const string Topic = "orders";
    private const string GroupId = "orders.handler";

    // in the future on purpose: Quartz fast-forwards a repeating trigger whose start is already in
    // the past (it does not replay missed repetitions), which would break the StartAt assertions.
    private static readonly DateTime _scheduledAt = DateTime.UtcNow.AddDays(1);

    // A real in-memory Quartz scheduler, never started — ScheduleJob persists to the RAM store without firing.
    // A unique instance name keeps each test's scheduler isolated in the shared repository.
    private static ISchedulerFactory Factory()
        => QuartzSchedulerBuilder.Create().UseProperties(new NameValueCollection
        {
            ["quartz.scheduler.instanceName"] = $"test-{Guid.NewGuid():N}",
            ["quartz.jobStore.type"] = "Quartz.Simpl.RAMJobStore, Quartz",
            ["quartz.threadPool.threadCount"] = "1"
        }).Build();

    private static Headers Headers(
        Guid? messageId = null,
        int? retryCount = null,
        params (string Key, byte[]? Value)[] extra
    )
    {
        Headers headers = new Headers();

        if (messageId is Guid id)
        {
            headers.Add(TransportHeaders.MessageId, id.ToByteArray());
        }

        if (retryCount is int count)
        {
            headers.Add(TransportHeaders.RetryCount, Encoding.UTF8.GetBytes(count.ToString()));
        }

        foreach ((string key, byte[]? value) in extra)
        {
            headers.Add(key, value);
        }

        return headers;
    }

    [Fact]
    public async Task Schedule_AFailedDelivery_KeysTheJobByGroupMessageIdAndRetryCountUnderTheTopic()
    {
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 2),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        IJobDetail? job = await scheduler.GetJobDetail(
            new JobKey($"{GroupId}:{messageId}:2", Topic),
            TestContext.Current.CancellationToken);

        Assert.NotNull(job);
        Assert.Equal(typeof(RetryJob), job.JobType);
        Assert.True(job.RequestsRecovery);
    }

    [Fact]
    public async Task Schedule_AFailedDelivery_ParksTheJobAsDurable()
    {
        // durable from birth: when the last repetition fails, Quartz completes the trigger — the
        // durable job must stay parked in the store as the dead-letter instead of dying with it.
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 2),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        IJobDetail? job = await scheduler.GetJobDetail(
            new JobKey($"{GroupId}:{messageId}:2", Topic),
            TestContext.Current.CancellationToken);

        Assert.NotNull(job);
        Assert.True(job.Durable);
    }

    [Fact]
    public async Task Schedule_AFailedDelivery_DescribesTheJobAndTriggerWithTheGroupId()
    {
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        JobKey key = new JobKey($"{GroupId}:{messageId}:1", Topic);
        IJobDetail job = (await scheduler.GetJobDetail(key, TestContext.Current.CancellationToken))!;
        ITrigger trigger = Assert.Single(await scheduler.GetTriggersOfJob(key, TestContext.Current.CancellationToken));

        Assert.Equal(GroupId, job.Description);
        Assert.Equal(GroupId, trigger.Description);
    }

    [Fact]
    public async Task Schedule_AGivenUtcTime_StartsTheTriggerAtIt()
    {
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        ITrigger trigger = Assert.Single(
            await scheduler.GetTriggersOfJob(
                new JobKey($"{GroupId}:{messageId}:1", Topic),
                TestContext.Current.CancellationToken));

        Assert.Equal(new DateTimeOffset(_scheduledAt), trigger.StartTimeUtc);
    }

    [Fact]
    public async Task Schedule_AFailedDelivery_StatesItsMisfireInstructionAndNoRetryPolicy()
    {
        // a fire missed while the scheduler was down runs at once with the repetitions it still had, whatever the
        // scheduler's default misfire handling; and no Quartz retry policy adds produces between the repetitions.
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 0),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        ISimpleTrigger trigger = Assert.IsAssignableFrom<ISimpleTrigger>(Assert.Single(
            await scheduler.GetTriggersOfJob(
                new JobKey($"{GroupId}:{messageId}:0", Topic),
                TestContext.Current.CancellationToken)));

        Assert.Equal(SimpleTriggerMisfireInstruction.NowWithExistingCount, trigger.MisfireInstruction);
        Assert.NotNull(trigger.RetryPolicy);
        Assert.Equal(0, trigger.RetryPolicy.MaxAttempts);
    }

    [Fact]
    public async Task Schedule_AFailedDelivery_RepeatsTheTriggerEveryFiveMinutesUpToMaxAttempts()
    {
        // the produce re-executions ARE the trigger's own repetitions — a failed produce has
        // nothing to schedule, and Quartz itself counts the fires and completes the trigger.
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        ISimpleTrigger trigger = Assert.IsAssignableFrom<ISimpleTrigger>(
            Assert.Single(
                await scheduler.GetTriggersOfJob(
                    new JobKey($"{GroupId}:{messageId}:1", Topic),
                    TestContext.Current.CancellationToken)));

        Assert.Equal(TimeSpan.FromMinutes(5), trigger.RepeatInterval);
        Assert.Equal(4, trigger.RepeatCount);
    }

    [Fact]
    public async Task Schedule_ATopicAndABody_WritesBothIntoTheJobData()
    {
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "hello"u8.ToArray(),
            Headers(messageId, 0),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        IJobDetail job = (await scheduler.GetJobDetail(
            new JobKey($"{GroupId}:{messageId}:0", Topic),
            TestContext.Current.CancellationToken))!;

        Assert.Equal(Topic, job.JobDataMap.GetString(RetryJob.TopicKey));
        Assert.Equal(
            "hello",
            Encoding.UTF8.GetString(Convert.FromBase64String(job.JobDataMap.GetString(RetryJob.BodyKey)!)));
    }

    [Fact]
    public async Task Schedule_WithANullAndADuplicatedHeader_StoresBothPreserved()
    {
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(
                messageId,
                0,
                ("k", "v"u8.ToArray()),
                ("n", null),
                ("dup", "1"u8.ToArray()),
                ("dup", "2"u8.ToArray())),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        IJobDetail job = (await scheduler.GetJobDetail(
            new JobKey($"{GroupId}:{messageId}:0", Topic),
            TestContext.Current.CancellationToken))!;
        List<KeyValuePair<string, byte[]?>> decoded = JsonSerializer.Deserialize<List<KeyValuePair<string, byte[]?>>>(
            job.JobDataMap.GetString(RetryJob.HeadersKey)!)!;

        Assert.Contains(decoded, header => header.Key == "k" && header.Value!.SequenceEqual("v"u8.ToArray()));
        Assert.Contains(decoded, header => header.Key == "n" && header.Value is null);
        Assert.Equal(2, decoded.Count(header => header.Key == "dup"));
    }

    [Fact]
    public async Task Schedule_TheSameDeliveryTwice_ReparksOneJobAtTheLatestTime()
    {
        // an at-least-once duplicate of the same failure must not throw nor duplicate the park: it
        // overwrites job and trigger, restarting the ladder from the newest scheduled time (which
        // also revives a dead-letter parked under the same key).
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();
        RetryScheduler sut = new RetryScheduler(factory);

        await sut.Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt,
            TestContext.Current.CancellationToken);
        await sut.Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt.AddMinutes(10),
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        JobKey key = Assert.Single(
            await scheduler.GetJobKeys(GroupMatcher<JobKey>.GroupEquals(Topic), TestContext.Current.CancellationToken));
        ITrigger trigger = Assert.Single(await scheduler.GetTriggersOfJob(key, TestContext.Current.CancellationToken));

        Assert.Equal($"{GroupId}:{messageId}:1", key.Name);
        Assert.Equal(new DateTimeOffset(_scheduledAt.AddMinutes(10)), trigger.StartTimeUtc);
    }

    [Fact]
    public async Task Schedule_NoMessageIdHeader_FallsBackToAFreshId()
    {
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(retryCount: 0),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        JobKey key = Assert.Single(
            await scheduler.GetJobKeys(GroupMatcher<JobKey>.GroupEquals(Topic), TestContext.Current.CancellationToken));

        Assert.Matches(
            @"^orders\.handler:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:0$",
            key.Name);
    }

    [Fact]
    public async Task Schedule_AMessageIdHeaderWithoutAValue_FallsBackToAFreshId()
    {
        ISchedulerFactory factory = Factory();
        Headers headers = Headers(retryCount: 0);
        headers.Add(TransportHeaders.MessageId, null);

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            headers,
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        JobKey key = Assert.Single(
            await scheduler.GetJobKeys(GroupMatcher<JobKey>.GroupEquals(Topic), TestContext.Current.CancellationToken));

        Assert.Matches(
            @"^orders\.handler:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:0$",
            key.Name);
    }

    [Fact]
    public async Task Schedule_TheSameEventForTwoSubscribers_ParksOneJobEach()
    {
        // two consumer groups fail the same delivery at the same step: each one parks its own retry, and
        // the second park must not replace the first.
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();
        RetryScheduler sut = new RetryScheduler(factory);

        await sut.Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt,
            TestContext.Current.CancellationToken);
        await sut.Schedule(
            Topic,
            "orders.audit",
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        IReadOnlyCollection<JobKey> keys = await scheduler.GetJobKeys(
            GroupMatcher<JobKey>.GroupEquals(Topic),
            TestContext.Current.CancellationToken);

        Assert.Equal(
            new string[] { $"orders.audit:{messageId}:1", $"{GroupId}:{messageId}:1" },
            keys.Select(key => key.Name).Order());
    }

    [Fact]
    public async Task Schedule_AFailedDelivery_GivesTheTriggerNoRetryPolicy()
    {
        // a retry policy that the application sets as the scheduler's default must not add fires to the ladder.
        Guid messageId = Guid.NewGuid();
        ISchedulerFactory factory = Factory();

        await new RetryScheduler(factory).Schedule(
            Topic,
            GroupId,
            "body"u8.ToArray(),
            Headers(messageId, 1),
            _scheduledAt,
            TestContext.Current.CancellationToken);

        IScheduler scheduler = await factory.GetScheduler(TestContext.Current.CancellationToken);
        ITrigger trigger = Assert.Single(
            await scheduler.GetTriggersOfJob(
                new JobKey($"{GroupId}:{messageId}:1", Topic),
                TestContext.Current.CancellationToken));

        Assert.Same(RetryPolicy.None, trigger.RetryPolicy);
    }
}
