using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>
/// The <see cref="ITopicRepository"/> over a Confluent.Kafka admin client. The client's errors come through its
/// error handler, never as raw lines on the standard error: a rejected credential ends the read at once, and any
/// other failure is reported with the client's last error, which names the real cause.
/// </summary>
internal sealed class TopicRepository : ITopicRepository
{
    // The window of each admin round-trip, so a run against a broker that does not answer ends with an error
    // instead of waiting for the client's own, longer, timeouts. A create request waits a little longer than
    // the operation it asks the broker for, so that the broker's own answer comes first.
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan _requestTimeout = TimeSpan.FromSeconds(45);

    // How long the dispose may wait for the client's threads, so the run always ends.
    private static readonly TimeSpan _disposeTimeout = TimeSpan.FromSeconds(10);

    private readonly IAdminClient _adminClient;
    private readonly TaskCompletionSource<Error> _credentialsRejected = new TaskCompletionSource<Error>(
        TaskCreationOptions.RunContinuationsAsynchronously);

    private Error? _lastError;
    private Task? _read;

    /// <summary>Builds the admin client.</summary>
    /// <param name="adminClientConfig">The connection of the admin user.</param>
    /// <param name="logger">The program's logger, which receives the client's own messages at Debug.</param>
    public TopicRepository(
        AdminClientConfig adminClientConfig,
        ILogger logger
    )
    {
        _adminClient = new AdminClientBuilder(adminClientConfig)
            .SetErrorHandler((_, error) => OnError(error))
            // without a handler, the client writes every log line to the standard error. The run reports its
            // failures through the error handler, so the client's messages only help to debug a connection.
            .SetLogHandler((_, log) => AdminLogger.KafkaLog(logger, log))
            .Build();
    }

    /// <inheritdoc />
    public async Task<Cluster> Describe()
    {
        // the cluster metadata lists the brokers and every topic that the user can describe, with its partitions
        // and their replicas. The call
        // blocks until it has an answer or its window ends, so it runs apart and races a rejected credential,
        // which the client only reports through the error handler.
        Task<Metadata> read = Task.Run(() => _adminClient.GetMetadata(_timeout));
        _read = read;

        Task first = await Task.WhenAny(read, _credentialsRejected.Task);

        if (first == _credentialsRejected.Task)
        {
            throw new KafkaException(await _credentialsRejected.Task);
        }

        Metadata metadata;

        try
        {
            metadata = await read;
        }
        catch (KafkaException exception) when (Volatile.Read(ref _lastError) is Error lastError)
        {
            // the call itself only says that no broker answered; the last error says why.
            throw new KafkaException(lastError, exception);
        }

        return new Cluster(
            metadata.Brokers.Count,
            metadata.Topics
                .Where(topic => !topic.Error.IsError)
                .Select(topic => new ExistingTopic(
                    topic.Topic,
                    topic.Partitions.Count,
                    topic.Partitions.Count == 0 ? 0 : topic.Partitions.Min(partition => partition.Replicas.Length)))
                .ToList());
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<CreateTopicReport>> Create(IReadOnlyList<Topic> topics)
    {
        List<TopicSpecification> specifications = topics
            .Select(topic => new TopicSpecification()
            {
                Name = topic.Name,
                NumPartitions = topic.Partitions,
                // the replication factor is always the broker's default: it belongs to the cluster, which sets it
                // for its broker count. The run reports it and warns when it is 1 on a cluster of more brokers.
                ReplicationFactor = -1
            })
            .ToList();

        try
        {
            await _adminClient.CreateTopicsAsync(
                specifications,
                new CreateTopicsOptions() { RequestTimeout = _requestTimeout, OperationTimeout = _timeout });

            return topics
                .Select(topic => new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.NoError) })
                .ToList();
        }
        catch (CreateTopicsException exception)
        {
            // the exception carries one report per topic of the batch, the created ones included.
            return exception.Results;
        }
    }

    /// <summary>
    /// Disposes the client, waiting a bounded time for its threads. A read that is still running after a rejected
    /// credential keeps the client: disposing it under the call is unsafe, and the run ends right after.
    /// </summary>
    public void Dispose()
    {
        if (_read is { IsCompleted: false })
        {
            return;
        }

        Task.Run(_adminClient.Dispose).Wait(_disposeTimeout);
    }

    /// <summary>Keeps the client's last error, and ends the read at once when the broker rejects the credentials.</summary>
    /// <param name="error">The error that the client reports.</param>
    private void OnError(Error error)
    {
        Volatile.Write(ref _lastError, error);

        // a wrong user or password does not get better with retries: the client would retry until the window ends.
        if (error.Code == ErrorCode.Local_Authentication)
        {
            _credentialsRejected.TrySetResult(error);
        }
    }
}
