using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

/// <summary>
/// A broker in memory: it knows some topics with their partition counts, rejects the topics it is told to
/// reject, and records every create request, so a test can read what the provisioning asked for.
/// </summary>
internal sealed class TopicAdminFake : ITopicAdmin
{
    private readonly Dictionary<string, int> _topics;
    private readonly Dictionary<string, string> _rejected;
    private readonly bool _unreachable;

    /// <summary>Creates the fake broker.</summary>
    /// <param name="topics">The topics that exist, with their partition counts.</param>
    /// <param name="rejected">The topics that a create request rejects, with the broker's reason.</param>
    /// <param name="unreachable">Whether every request fails as if no broker answered.</param>
    public TopicAdminFake(
        IReadOnlyDictionary<string, int>? topics = null,
        IReadOnlyDictionary<string, string>? rejected = null,
        bool unreachable = false
    )
    {
        _topics = new Dictionary<string, int>(topics ?? new Dictionary<string, int>());
        _rejected = new Dictionary<string, string>(rejected ?? new Dictionary<string, string>());
        _unreachable = unreachable;
    }

    /// <summary>The topics of each create request, in the order of the requests.</summary>
    public List<IReadOnlyList<TopicSpecification>> CreateRequests { get; } = new List<IReadOnlyList<TopicSpecification>>();

    /// <summary>The topics that the broker has now, with their partition counts.</summary>
    public IReadOnlyDictionary<string, int> Topics => _topics;

    /// <summary>Whether the provisioning disposed the client.</summary>
    public bool Disposed { get; private set; }

    /// <inheritdoc />
    public Task<IReadOnlyDictionary<string, int>> Partitions(CancellationToken cancellationToken)
    {
        if (_unreachable)
        {
            throw new KafkaException(new Error(ErrorCode.Local_Transport, "Broker transport failure"));
        }

        return Task.FromResult<IReadOnlyDictionary<string, int>>(new Dictionary<string, int>(_topics));
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<CreateTopicReport>> Create(
        IReadOnlyList<TopicSpecification> topics,
        CancellationToken cancellationToken
    )
    {
        CreateRequests.Add(topics);

        List<CreateTopicReport> reports = new List<CreateTopicReport>();

        foreach (TopicSpecification topic in topics)
        {
            if (_rejected.TryGetValue(topic.Name, out string? reason))
            {
                reports.Add(new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.PolicyViolation, reason) });

                continue;
            }

            _topics[topic.Name] = topic.NumPartitions;
            reports.Add(new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.NoError) });
        }

        return Task.FromResult<IReadOnlyList<CreateTopicReport>>(reports);
    }

    /// <inheritdoc />
    public void Dispose() => Disposed = true;
}
