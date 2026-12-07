using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using Quartz;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Infrastructure;

/// <summary>
/// The parked retry's job: produces the delivery back to its topic each time its repeating trigger
/// fires (see <see cref="RetryScheduler"/>).
/// </summary>
/// <remarks>
/// <para>
/// A successful produce deletes the job — pending repetitions included. A failed produce writes and
/// handles nothing: the exception just bubbles — Quartz wraps it and hands it to any job listeners —
/// and the trigger repeats the produce on its own. The dead-letter needs no code at all: with the
/// attempts exhausted Quartz completes the trigger, and the job — durable — stays parked in the
/// store, trigger-less and visible, re-firable with <c>IScheduler.TriggerJob</c> (a re-fire that
/// fails again just stays parked; one that finally succeeds deletes the job).
/// </para>
/// <para>
/// A delete that fails after the produce unschedules every trigger of the job, so the repetitions
/// do not produce the message again; the job stays in the store, trigger-less. A trigger-less job is
/// therefore a dead-letter or a produced retry whose delete failed: check the topic before a
/// <c>TriggerJob</c>.
/// </para>
/// <para>
/// No Quartz retry policy: the trigger's own repetitions are the retries, so a scheduler-wide
/// <c>UseDefaultRetryPolicy</c> must not add extra produces between them. The attribute also covers
/// the jobs parked by an earlier version.
/// </para>
/// <para>
/// One execution of a job runs at a time (<see cref="DisallowConcurrentExecutionAttribute"/>): a
/// recovery firing, a manual re-fire or a repetition that comes while a fire still runs waits for it,
/// and the delete of a successful fire takes it away, so the delivery is produced once. The produce
/// and the delete ignore the shutdown token: a canceled produce stays in the client's queue and is
/// still delivered, so a job kept after it would produce the delivery a second time. The produce
/// stays bounded by the producer's message timeout.
/// </para>
/// </remarks>
[DisallowConcurrentExecution]
[RetryPolicy(0)]
internal sealed class RetryJob : IJob
{
    public const string TopicKey = "topic";
    public const string BodyKey = "body";
    public const string HeadersKey = "headers";

    private readonly IProducer _producer;

    /// <summary>Creates the job over the outbound producer.</summary>
    /// <param name="producer">The outbound gate — the retry is produced through it.</param>
    public RetryJob(IProducer producer)
    {
        _producer = producer;
    }

    /// <inheritdoc />
    public async ValueTask Execute(
        IJobExecutionContext context,
        CancellationToken cancellationToken
    )
    {
        string topic = Topic(context.MergedJobDataMap);
        byte[] body = Body(context.MergedJobDataMap);
        Headers headers = Headers(context.MergedJobDataMap);

        // a failed produce just throws: Quartz wraps it and hands it to the job listeners, and the
        // trigger repeats the produce on its own until the attempts run out — nothing to do here.
        // CancellationToken.None: a canceled produce is still delivered, so the job must not survive it.
        await _producer.Produce(
            topic,
            new Message<Null, byte[]> { Value = body, Headers = headers },
            CancellationToken.None);

        // produced: the job is done for good — deleting the durable job takes any pending
        // repetition with it (and cleans up a re-fired dead-letter). A store that refuses the delete
        // must not let the trigger produce the message again.
        try
        {
            await context.Scheduler.DeleteJob(context.JobDetail.Key, CancellationToken.None);
        }
        catch (Exception exception) when (exception is not JobExecutionException)
        {
            throw new JobExecutionException("The retry was produced, but its job could not be deleted.", exception)
            {
                UnscheduleAllTriggers = true
            };
        }
    }

    private static string Topic(JobDataMap data)
    {
        string? value = data.GetString(TopicKey);

        if (string.IsNullOrEmpty(value))
        {
            throw new InvalidOperationException($"Retry job data is empty '{TopicKey}'.");
        }

        return value;
    }

    private static byte[] Body(JobDataMap data)
    {
        string? value = data.GetString(BodyKey);

        if (string.IsNullOrEmpty(value))
        {
            throw new InvalidOperationException($"Retry job data is empty '{BodyKey}'.");
        }

        return Convert.FromBase64String(value);
    }

    private static Headers Headers(JobDataMap data)
    {
        string? value = data.GetString(HeadersKey);

        if (string.IsNullOrEmpty(value))
        {
            throw new InvalidOperationException($"Retry job data is empty '{HeadersKey}'.");
        }

        Headers headers = new Headers();

        foreach (KeyValuePair<string, byte[]?> header
            in JsonSerializer.Deserialize<List<KeyValuePair<string, byte[]?>>>(value)
            ?? new List<KeyValuePair<string, byte[]?>>())
        {
            headers.Add(header.Key, header.Value);
        }

        return headers;
    }
}
