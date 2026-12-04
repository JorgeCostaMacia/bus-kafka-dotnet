using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

/// <summary>
/// A broker in memory: it knows some topics with their partition counts, rejects the topics it is told to
/// reject, and records every create request, so a test can read what the provisioning asked for.
/// </summary>
internal sealed class TopicRepositoryFake : ITopicRepository
{
    private readonly Dictionary<string, int> _topics;
    private readonly Dictionary<string, string> _rejected;
    private readonly bool _unreachable;
    private readonly bool _credentialsRejected;

    /// <summary>Creates the fake broker.</summary>
    /// <param name="topics">The topics that exist, with their partition counts.</param>
    /// <param name="rejected">The topics that a create request rejects, with the broker's reason.</param>
    /// <param name="unreachable">Whether every request fails as if no broker answered.</param>
    /// <param name="credentialsRejected">Whether the broker rejects the credentials.</param>
    public TopicRepositoryFake(
        IReadOnlyDictionary<string, int>? topics = null,
        IReadOnlyDictionary<string, string>? rejected = null,
        bool unreachable = false,
        bool credentialsRejected = false
    )
    {
        _topics = new Dictionary<string, int>(topics ?? new Dictionary<string, int>());
        _rejected = new Dictionary<string, string>(rejected ?? new Dictionary<string, string>());
        _unreachable = unreachable;
        _credentialsRejected = credentialsRejected;
    }

    /// <summary>The topics of each create request, in the order of the requests.</summary>
    public List<IReadOnlyList<Topic>> CreateRequests { get; } = new List<IReadOnlyList<Topic>>();

    /// <summary>The topics that the broker has now, with their partition counts.</summary>
    public IReadOnlyDictionary<string, int> Topics => _topics;

    /// <summary>Whether the provisioning disposed the client.</summary>
    public bool Disposed { get; private set; }

    /// <inheritdoc />
    Task<IReadOnlyList<Topic>> ITopicRepository.Topics()
    {
        if (_credentialsRejected)
        {
            throw new KafkaException(new Error(ErrorCode.Local_Authentication, "SASL authentication error"));
        }

        if (_unreachable)
        {
            throw new KafkaException(new Error(ErrorCode.Local_Transport, "Broker transport failure"));
        }

        return Task.FromResult<IReadOnlyList<Topic>>(
            _topics.Select(topic => new Topic(topic.Key, topic.Value)).ToList());
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<CreateTopicReport>> Create(IReadOnlyList<Topic> topics)
    {
        CreateRequests.Add(topics);

        List<CreateTopicReport> reports = new List<CreateTopicReport>();

        foreach (Topic topic in topics)
        {
            if (_rejected.TryGetValue(topic.Name, out string? reason))
            {
                reports.Add(new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.PolicyViolation, reason) });

                continue;
            }

            _topics[topic.Name] = topic.Partitions;
            reports.Add(new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.NoError) });
        }

        return Task.FromResult<IReadOnlyList<CreateTopicReport>>(reports);
    }

    /// <inheritdoc />
    public void Dispose() => Disposed = true;
}
