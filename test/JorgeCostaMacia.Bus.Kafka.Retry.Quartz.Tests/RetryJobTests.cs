using System.Collections.Specialized;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Tests.Support;
using Quartz;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Tests;

public sealed class RetryJobTests
{
    private readonly ProducerFake _producer = new ProducerFake();

    private static string EncodeHeaders(params (string Key, byte[]? Value)[] headers)
        => JsonSerializer.Serialize(
            headers.Select(header => new KeyValuePair<string, byte[]?>(header.Key, header.Value)));

    private static JobDataMap Data(
        string topic = "orders",
        byte[]? body = null,
        string? headers = null
    )
        => new JobDataMap()
        {
            [RetryJob.TopicKey] = topic,
            [RetryJob.BodyKey] = Convert.ToBase64String(body ?? "body"u8.ToArray()),
            [RetryJob.HeadersKey] = headers ?? "[]"
        };

    [Fact]
    public async Task Execute_WithATopicAndABody_ProducesTheBodyToTheTopic()
    {
        await Execute(Data(topic: "orders", body: "hello"u8.ToArray()));

        (string topic, Message<Null, byte[]> message) = Assert.Single(_producer.Produced);
        Assert.Equal("orders", topic);
        Assert.Equal("hello", Encoding.UTF8.GetString(message.Value));
    }

    [Fact]
    public async Task Execute_WithANullAndADuplicatedHeader_ProducesBothPreserved()
    {
        await Execute(
            Data(
                headers: EncodeHeaders(
                    ("k", "v"u8.ToArray()),
                    ("n", null),
                    ("dup", "1"u8.ToArray()),
                    ("dup", "2"u8.ToArray()))));

        Message<Null, byte[]> message = Assert.Single(_producer.Produced).Message;
        Assert.Equal("v", Encoding.UTF8.GetString(message.Headers.GetLastBytes("k")));
        Assert.Null(Assert.Single(message.Headers, header => header.Key == "n").GetValueBytes());
        Assert.Equal(2, message.Headers.Count(header => header.Key == "dup"));
    }

    [Fact]
    public async Task Execute_NoHeaders_ProducesEmptyHeaders()
    {
        await Execute(Data(headers: "[]"));

        Message<Null, byte[]> message = Assert.Single(_producer.Produced).Message;
        Assert.Empty(message.Headers);
    }

    [Fact]
    public async Task Execute_MissingTopic_ThrowsAndProducesNothing()
    {
        JobDataMap data = Data();
        data.Remove(RetryJob.TopicKey);

        await Assert.ThrowsAnyAsync<Exception>(() => Execute(data));
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Execute_MissingBody_ThrowsAndProducesNothing()
    {
        JobDataMap data = Data();
        data.Remove(RetryJob.BodyKey);

        await Assert.ThrowsAnyAsync<Exception>(() => Execute(data));
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Execute_ProduceSucceedsWithRepetitionsPending_DeletesTheJobAndItsTrigger()
    {
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();

        await Execute(Data(), job, trigger, scheduler);

        Assert.Single(_producer.Produced);
        Assert.Null(await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken));
        Assert.Empty(await scheduler.GetTriggersOfJob(job.Key, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Execute_ProduceFails_RethrowsAndLeavesTheJobUntouched()
    {
        // the failure path is pure Quartz lifecycle: the exception bubbles (Quartz wraps it for the
        // job listeners) and the trigger repeats the produce on its own, so the job must leave the
        // store exactly as it found it — job, trigger and description intact.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();
        _producer.Failure = new InvalidOperationException("boom");

        await Assert.ThrowsAsync<InvalidOperationException>(() => Execute(Data(), job, trigger, scheduler));

        IJobDetail? parked = await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken);
        Assert.NotNull(parked);
        Assert.True(parked.Durable);
        Assert.Equal("orders.handler", parked.Description);
        Assert.Single(await scheduler.GetTriggersOfJob(job.Key, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Execute_RefiredDeadLetterFails_StaysParked()
    {
        // a parked dead-letter (durable, trigger-less) re-fired with IScheduler.TriggerJob that
        // fails again must let the failure bubble and stay parked, untouched.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed(parked: true);
        _producer.Failure = new InvalidOperationException("boom");

        await Assert.ThrowsAsync<InvalidOperationException>(() => Execute(Data(), job, trigger, scheduler));

        IJobDetail? parked = await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken);
        Assert.NotNull(parked);
        Assert.True(parked.Durable);
    }

    [Fact]
    public async Task Execute_RefiredDeadLetterSucceeds_DeletesTheJob()
    {
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed(parked: true);

        await Execute(Data(), job, trigger, scheduler);

        Assert.Single(_producer.Produced);
        Assert.Null(await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken));
    }

    [Fact]
    public void RetryJob_IsDeclared_RunsOneExecutionAtATime() =>
        // a recovery firing, a manual re-fire or a late repetition must wait for a running fire, or the
        // delivery is produced twice.
        Assert.True(Attribute.IsDefined(typeof(RetryJob), typeof(DisallowConcurrentExecutionAttribute)));

    [Fact]
    public void RetryJob_DeclaresNoQuartzRetry()
    {
        // the trigger's repetitions are the retries: a scheduler-wide default policy must not add produces. The
        // attribute, unlike the trigger's own policy, also covers the jobs parked by an earlier version.
        RetryPolicyAttribute attribute = Assert.Single(
            typeof(RetryJob).GetCustomAttributes(typeof(RetryPolicyAttribute), inherit: false)
                .Cast<RetryPolicyAttribute>());
        Assert.Equal(0, attribute.Policy.MaxAttempts);
    }

    [Fact]
    public async Task Execute_TheDeleteFails_UnschedulesTheTriggers()
    {
        // the store refused the delete: the job says so to Quartz, which stops the repetitions of a message
        // already produced.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();
        await scheduler.Shutdown(false, TestContext.Current.CancellationToken);

        JobExecutionException exception = await Assert.ThrowsAsync<JobExecutionException>(
            () => Execute(Data(), job, trigger, scheduler));

        Assert.True(exception.UnscheduleAllTriggers);
        Assert.NotNull(exception.InnerException);
        Assert.Single(_producer.Produced);
    }

    [Fact]
    public async Task Execute_ACanceledFire_ProducesWithoutTheShutdownToken()
    {
        // a canceled produce of the real client is still delivered: the job must not be kept after it.
        using CancellationTokenSource shutdown = new CancellationTokenSource();
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();
        await shutdown.CancelAsync();

        await new RetryJob(_producer).Execute(
            new JobExecutionContextFake(Data(), job, trigger, scheduler),
            shutdown.Token);

        Assert.Equal(CancellationToken.None, Assert.Single(_producer.Tokens));
        Assert.Null(await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken));
    }

    /// <summary>Fires the job over a freshly seeded scheduler — for tests that only exercise the produce.</summary>
    private async Task Execute(JobDataMap data)
    {
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();

        await Execute(data, job, trigger, scheduler);
    }

    private Task Execute(
        JobDataMap data,
        IJobDetail job,
        ITrigger trigger,
        IScheduler scheduler
    )
        => new RetryJob(_producer).Execute(
            new JobExecutionContextFake(data, job, trigger, scheduler),
            TestContext.Current.CancellationToken).AsTask();

    /// <summary>
    /// A real in-memory scheduler (never started) seeded with the durable job — with its repeating
    /// trigger, or trigger-less like a parked dead-letter.
    /// </summary>
    private static async Task<(IScheduler Scheduler, IJobDetail Job, ITrigger Trigger)> Seed(bool parked = false)
    {
        IScheduler scheduler = await QuartzSchedulerBuilder.Create().UseProperties(new NameValueCollection
        {
            ["quartz.scheduler.instanceName"] = $"test-{Guid.NewGuid():N}",
            ["quartz.jobStore.type"] = "Quartz.Simpl.RAMJobStore, Quartz",
            ["quartz.threadPool.threadCount"] = "1"
        }).Build().GetScheduler(TestContext.Current.CancellationToken);

        IJobDetail job = JobBuilder.Create<RetryJob>()
            .WithIdentity("orders.handler:message-1:0", "orders")
            .WithDescription("orders.handler")
            .StoreDurably()
            .Build();

        ITrigger trigger = TriggerBuilder.Create()
            .ForJob(job)
            .WithIdentity("orders.handler:message-1:0", "orders")
            .StartAt(DateTimeOffset.UtcNow.AddMinutes(30))
            .WithSimpleSchedule(schedule => schedule.WithInterval(TimeSpan.FromMinutes(5)).WithRepeatCount(4))
            .Build();

        if (parked)
        {
            await scheduler.AddJob(job, new AddJobOptions(), TestContext.Current.CancellationToken);
        }
        else
        {
            await scheduler.ScheduleJob(job, trigger, new ScheduleJobOptions(), TestContext.Current.CancellationToken);
        }

        return (scheduler, job, trigger);
    }
}
