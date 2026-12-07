using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

/// <summary>
/// A broker in memory: it knows some topics with their partition counts, gives every topic the same replication
/// factor, rejects the topics it is told to reject, and records every create request, so a test can read what the
/// provisioning asked for.
/// </summary>
internal sealed class TopicRepositoryFake : ITopicRepository
{
    private readonly Dictionary<string, int> _topics;
    private readonly Dictionary<string, string> _rejected;
    private readonly HashSet<string> _created = new HashSet<string>();
    private readonly bool _unreachable;
    private readonly bool _credentialsRejected;
    private readonly int _brokers;
    private readonly int _replicationFactor;

    /// <summary>Creates the fake broker.</summary>
    /// <param name="topics">The topics that exist, with their partition counts.</param>
    /// <param name="rejected">The topics that a create request rejects, with the broker's reason.</param>
    /// <param name="unreachable">Whether every request fails as if no broker answered.</param>
    /// <param name="credentialsRejected">Whether the broker rejects the credentials.</param>
    /// <param name="brokers">How many brokers the cluster has.</param>
    /// <param name="replicationFactor">The replication factor of every topic.</param>
    public TopicRepositoryFake(
        IReadOnlyDictionary<string, int>? topics = null,
        IReadOnlyDictionary<string, string>? rejected = null,
        bool unreachable = false,
        bool credentialsRejected = false,
        int brokers = 1,
        int replicationFactor = 1
    )
    {
        _topics = new Dictionary<string, int>(topics ?? new Dictionary<string, int>());
        _rejected = new Dictionary<string, string>(rejected ?? new Dictionary<string, string>());
        _unreachable = unreachable;
        _credentialsRejected = credentialsRejected;
        _brokers = brokers;
        _replicationFactor = replicationFactor;
    }

    /// <summary>The topics of each create request, in the order of the requests.</summary>
    public List<IReadOnlyList<Topic>> CreateRequests { get; } = new List<IReadOnlyList<Topic>>();

    /// <summary>The topics that the broker has now, with their partition counts.</summary>
    public IReadOnlyDictionary<string, int> Topics => _topics;

    /// <summary>Whether the provisioning disposed the client.</summary>
    public bool Disposed { get; private set; }

    /// <summary>When set, thrown by every describe — a failure that is not a Kafka error.</summary>
    public Exception? DescribeFailure { get; set; }

    /// <summary>When set, thrown by every create request — a failure that is not a Kafka error.</summary>
    public Exception? CreateFailure { get; set; }

    /// <summary>When set, a describe does not list the topics that a create request created, as when the new topics
    /// have not reached the metadata yet.</summary>
    public bool HidesCreated { get; set; }

    /// <summary>The topics that a create request answers with <see cref="ErrorCode.TopicAlreadyExists"/>, as when
    /// another run created them between the read and the create.</summary>
    public HashSet<string> CreatedByAnotherRun { get; } = new HashSet<string>();

    /// <summary>How many describes ran.</summary>
    public int Describes { get; private set; }

    /// <inheritdoc />
    public Task<Cluster> Describe()
    {
        Describes++;

        if (DescribeFailure is not null)
        {
            throw DescribeFailure;
        }

        if (_credentialsRejected)
        {
            throw new KafkaException(new Error(ErrorCode.Local_Authentication, "SASL authentication error"));
        }

        if (_unreachable)
        {
            throw new KafkaException(new Error(ErrorCode.Local_Transport, "Broker transport failure"));
        }

        return Task.FromResult(new Cluster(
            _brokers,
            _topics
                .Where(topic => !_created.Contains(topic.Key))
                .Select(topic => new ExistingTopic(topic.Key, topic.Value, _replicationFactor))
                .ToList()));
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<CreateTopicReport>> Create(IReadOnlyList<Topic> topics)
    {
        CreateRequests.Add(topics);

        if (CreateFailure is not null)
        {
            throw CreateFailure;
        }

        List<CreateTopicReport> reports = new List<CreateTopicReport>();

        foreach (Topic topic in topics)
        {
            if (_rejected.TryGetValue(topic.Name, out string? reason))
            {
                reports.Add(new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.PolicyViolation, reason) });

                continue;
            }

            if (CreatedByAnotherRun.Contains(topic.Name))
            {
                reports.Add(new CreateTopicReport()
                {
                    Topic = topic.Name,
                    Error = new Error(ErrorCode.TopicAlreadyExists, "Topic already exists.")
                });

                continue;
            }

            _topics[topic.Name] = topic.Partitions;

            if (HidesCreated)
            {
                _created.Add(topic.Name);
            }

            reports.Add(new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.NoError) });
        }

        return Task.FromResult<IReadOnlyList<CreateTopicReport>>(reports);
    }

    /// <inheritdoc />
    public void Dispose() => Disposed = true;
}
