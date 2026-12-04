using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Support;

/// <summary>In-memory retry scheduler capturing every parked retry, with an optional failure to throw.</summary>
internal sealed class RetrySchedulerFake : IRetryScheduler
{
    public List<(string Topic, string GroupId, byte[] Body, Headers Headers, DateTime ScheduledAt)> Scheduled { get; }
        = new List<(string Topic, string GroupId, byte[] Body, Headers Headers, DateTime ScheduledAt)>();

    public Exception? Failure { get; set; }

    public Task Schedule(
        string topic,
        string groupId,
        byte[] body,
        Headers headers,
        DateTime scheduledAt,
        CancellationToken cancellationToken
    )
    {
        // a faulted task, never a synchronous throw — the real scheduler is asynchronous.
        if (Failure is not null)
        {
            return Task.FromException(Failure);
        }

        Scheduled.Add((topic, groupId, body, headers, scheduledAt));

        return Task.CompletedTask;
    }
}
