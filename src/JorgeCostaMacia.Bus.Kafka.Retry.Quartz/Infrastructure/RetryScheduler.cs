using System.Globalization;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using Quartz;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Infrastructure;

/// <summary>
/// The Quartz-backed retry scheduler: parks the delivery as a durable <see cref="RetryJob"/> with a
/// single repeating trigger — the first fire exactly at the scheduled time, then one repetition
/// every five minutes while the produce keeps failing: <see cref="Attempts"/> re-executions after
/// the first fire, the same semantics as the bus's retries.
/// </summary>
/// <remarks>
/// <para>
/// The failure path is write-free — pure Quartz lifecycle: the trigger repeats the produce on its
/// own and counts its fires, so a failed produce has nothing to schedule and nothing to persist;
/// and when the last repetition fails, Quartz completes the trigger and the job — durable — stays
/// parked in the store as the dead-letter, with no conversion write (see <see cref="RetryJob"/>).
/// </para>
/// <para>
/// The job is keyed <c>{groupId}:{messageId}:{retryCount}</c> in the topic's group and parked with
/// <c>replace</c> — last write wins: an at-least-once duplicate delivery of the same failure
/// re-parks the same key, overwriting job and trigger with a fresh ladder (and reviving a
/// dead-letter parked under that key instead of silently skipping it). The consumer group keeps the
/// subscribers of one event apart: each one that fails the same delivery parks its own retry,
/// targeted to it.
/// </para>
/// <para>
/// A fire missed while the scheduler was down runs at once, with the repetitions it still had: the
/// trigger states its misfire instruction (<c>NowWithExistingCount</c>), so the scheduler's default
/// misfire handling does not decide it. The trigger takes <see cref="RetryPolicy.None"/>, so a retry
/// policy that the application sets as the scheduler's default never adds fires to the ladder above.
/// </para>
/// </remarks>
internal sealed class RetryScheduler : IRetryScheduler
{
    private const int Attempts = 4;

    private static readonly TimeSpan _interval = TimeSpan.FromMinutes(5);

    private readonly ISchedulerFactory _schedulerFactory;

    /// <summary>Creates the scheduler over the Quartz scheduler factory.</summary>
    /// <param name="schedulerFactory">The factory resolving the configured Quartz scheduler.</param>
    public RetryScheduler(ISchedulerFactory schedulerFactory)
    {
        _schedulerFactory = schedulerFactory;
    }

    /// <inheritdoc />
    public async Task Schedule(
        string topic,
        string groupId,
        byte[] body,
        Headers headers,
        DateTime scheduledAt,
        CancellationToken cancellationToken
    )
    {
        IScheduler scheduler = await _schedulerFactory.GetScheduler(cancellationToken);

        string identity = $"{groupId}:{MessageId(headers)}:{RetryCount(headers)}";

        IJobDetail job = JobBuilder.Create<RetryJob>()
            .WithIdentity(identity, topic)
            .WithDescription(groupId)
            .UsingJobData(RetryJob.TopicKey, topic)
            .UsingJobData(RetryJob.BodyKey, Convert.ToBase64String(body))
            .UsingJobData(
                RetryJob.HeadersKey,
                JsonSerializer.Serialize(
                    headers.Select(header => new KeyValuePair<string, byte[]?>(header.Key, header.GetValueBytes()))))
            .StoreDurably()
            .RequestRecovery()
            .Build();

        ITrigger trigger = TriggerBuilder.Create()
            .WithIdentity(identity, topic)
            .WithDescription(groupId)
            .StartAt(new DateTimeOffset(DateTime.SpecifyKind(scheduledAt, DateTimeKind.Utc)))
            // a fire missed while the scheduler was down (e.g. a maintenance window) runs on recovery with
            // the repetitions it still had, instead of being skipped — no delivery silently dropped.
            .WithSimpleSchedule(schedule => schedule
                .WithInterval(_interval)
                .WithRepeatCount(Attempts)
                .WithMisfireInstruction(SimpleTriggerMisfireInstruction.NowWithExistingCount))
            .WithRetryPolicy(RetryPolicy.None)
            .Build();

        // last write wins: an at-least-once duplicate of the same failure re-parks the same key —
        // job and trigger overwritten, the ladder restarts fresh — and a dead-letter parked under
        // that key is revived by the new ladder instead of blocking the park.
        await scheduler.ScheduleJob(job, new ITrigger[] { trigger }, ScheduleJobOptions.Replacing, cancellationToken);
    }

    private static Guid MessageId(Headers headers)
        => headers.TryGetLastBytes(TransportHeaders.MessageId, out byte[] id) && id is { Length: 16 }
            ? new Guid(id)
            : Guid.CreateVersion7();

    private static int RetryCount(Headers headers)
        => headers.TryGetLastBytes(TransportHeaders.RetryCount, out byte[] retry)
            && retry is not null
            && int.TryParse(
                Encoding.UTF8.GetString(retry),
                NumberStyles.Integer,
                CultureInfo.InvariantCulture,
                out int value)
            ? value
            : 0;
}
