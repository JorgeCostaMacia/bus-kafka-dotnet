using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;

/// <summary>
/// Raw Confluent.Kafka access for the failure-lane tests: builds bare clients straight against the
/// container from the same <c>Bus:Producer</c> / <c>Bus:Consumer</c> config the fixture builds, and
/// reads back what the bus parked. It deliberately bypasses the bus so the assertions observe the
/// broker's own state — the message truly sitting on <c>{topic}.error</c> / <c>{topic}.fault</c>, the
/// exception the real client raises for a produce it cannot complete — rather than trusting the bus to
/// report on itself.
/// <para>
/// A park lane is a <b>topic</b>, not a queue. The tests create the source topic and its park topic with
/// <see cref="CreateTopicsAsync"/> before the host starts, so no step waits for a topic that the first
/// produce creates. The reader is assigned every partition of the park topic at
/// <see cref="Offset.Beginning"/>: it joins no consumer group, so it reads the parked message from offset
/// zero with no rebalance to wait for.
/// </para>
/// </summary>
internal static class Broker
{
    // How many times CreateTopicsAsync tries, each time with a new client that can find a controller
    // that the client before it did not.
    private const int CreateAttempts = 4;

    // The window of an admin round-trip: the default controller-wait is ~60s, which the client can
    // exhaust ("Failed while waiting for controller: Local_TimedOut") when this suite runs alongside the
    // other broker containers and controller discovery is slow under that load. A 90s window absorbs
    // that contention while staying bounded.
    private static readonly TimeSpan _adminTimeout = TimeSpan.FromSeconds(90);

    // The window of one CreateTopicsAsync try: shorter than the admin window, because the next try
    // starts with a new client.
    private static readonly TimeSpan _createAttemptTimeout = TimeSpan.FromSeconds(30);

    /// <summary>The bare bootstrap the fixture mapped for the container (both bus sections carry the same
    /// authority).</summary>
    /// <param name="configuration">The configuration the fixture built.</param>
    /// <returns>The <c>host:port</c> bootstrap list.</returns>
    public static string BootstrapServers(IConfiguration configuration)
        => configuration["Bus:Consumer:BootstrapServers"]!;

    /// <summary>
    /// Creates the topics with one partition and a replication factor of one, and awaits the admin
    /// round-trip, so the topics exist before the caller starts the host. A topic that already exists is
    /// not an error: it is the state the caller wants.
    /// <para>
    /// When all the suites run at the same time, an admin client can fail to find the controller of a
    /// broker that started a short time before ("Failed while waiting for controller"). So a failed
    /// attempt is done again, up to <see cref="CreateAttempts"/> times, each time with a new client that
    /// asks the broker for the controller again.
    /// </para>
    /// </summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <param name="topics">The topics to create.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public static async Task CreateTopicsAsync(
        IConfiguration configuration,
        IReadOnlyList<string> topics,
        CancellationToken cancellationToken
    )
    {
        for (int attempt = 1; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            using IAdminClient admin = Admin(configuration);

            try
            {
                await admin.CreateTopicsAsync(
                    topics.Select(topic => new TopicSpecification
                    {
                        Name = topic,
                        NumPartitions = 1,
                        ReplicationFactor = 1
                    }),
                    CreateOptions(_createAttemptTimeout));

                return;
            }
            catch (CreateTopicsException exception) when (exception.Results.All(
                result => result.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
            {
                // Every topic exists now: the ones this call created and the ones that were already there.
                return;
            }
            catch (KafkaException) when (attempt < CreateAttempts)
            {
                // The next attempt uses a new client. A topic that this attempt created is already there
                // then, and the next attempt accepts it.
            }
        }
    }

    /// <summary>
    /// Waits for one message on a park topic and returns it, or <see langword="null"/> if nothing is
    /// parked within the timeout. See the overload that waits until the parked messages are enough.
    /// </summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <param name="topic">The park topic to read (e.g. <c>{topic}.error</c>); it must exist.</param>
    /// <param name="timeout">How long to wait for the topic to hold a message.</param>
    /// <param name="logs">The host's log, so a park that the bus reports as failed stops the wait at once.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The parked delivery, or <see langword="null"/> if none arrived in time.</returns>
    public static async Task<ConsumeResult<Ignore, byte[]>?> WaitForParkedAsync(
        IConfiguration configuration,
        string topic,
        TimeSpan timeout,
        LogCapture logs,
        CancellationToken cancellationToken
    )
    {
        IReadOnlyList<ConsumeResult<Ignore, byte[]>> parked = await WaitForParkedAsync(
            configuration,
            topic,
            read => read.Count >= 1,
            timeout,
            logs,
            cancellationToken);

        return parked.Count > 0 ? parked[0] : null;
    }

    /// <summary>
    /// Reads a park topic until the messages read are <paramref name="enough"/>: a bare consumer is assigned every
    /// partition of the topic (read from the broker's metadata) at <see cref="Offset.Beginning"/> and polls
    /// in short bounded passes. It joins no consumer group, so the first pass already reads. When the bus
    /// logs that it could not park a delivery, the wait fails at once with the logged exception. When the
    /// timeout elapses first, it returns the messages it read.
    /// </summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <param name="topic">The park topic to read (e.g. <c>{topic}.error</c>); it must exist.</param>
    /// <param name="enough">Whether the messages read so far are all the caller waits for.</param>
    /// <param name="timeout">How long to wait for the topic to hold enough messages.</param>
    /// <param name="logs">The host's log, so a park that the bus reports as failed stops the wait at once.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The parked deliveries, in the order they were read.</returns>
    public static async Task<IReadOnlyList<ConsumeResult<Ignore, byte[]>>> WaitForParkedAsync(
        IConfiguration configuration,
        string topic,
        Func<IReadOnlyList<ConsumeResult<Ignore, byte[]>>, bool> enough,
        TimeSpan timeout,
        LogCapture logs,
        CancellationToken cancellationToken
    )
    {
        List<TopicPartitionOffset> partitions = Partitions(configuration, topic);

        ConsumerConfig config = new ConsumerConfig()
        {
            BootstrapServers = BootstrapServers(configuration),
            SecurityProtocol = SecurityProtocol.Plaintext,
            // The reader is assigned its partitions and commits nothing, so the group only names the
            // client: a throwaway id keeps it apart from the bus's groups.
            GroupId = "readback-" + Guid.NewGuid().ToString("N"),
            EnableAutoCommit = false,
            EnablePartitionEof = false
        };

        using IConsumer<Ignore, byte[]> consumer = new ConsumerBuilder<Ignore, byte[]>(config).Build();

        consumer.Assign(partitions);

        List<ConsumeResult<Ignore, byte[]>> parked = new List<ConsumeResult<Ignore, byte[]>>();
        DateTime deadline = DateTime.UtcNow.Add(timeout);

        try
        {
            while (!enough(parked) && DateTime.UtcNow < deadline)
            {
                if (logs.Failure is string failure)
                {
                    Assert.Fail(failure);
                }

                // A short bounded poll: returns null on an empty pass, a delivery once a parked message
                // is readable.
                ConsumeResult<Ignore, byte[]>? result = consumer.Consume(TimeSpan.FromMilliseconds(100));

                if (result?.Message is not null)
                {
                    parked.Add(result);

                    continue;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken);
            }

            return parked;
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>Builds a bare producer to inject bytes straight onto a topic, bypassing the bus (its envelope, its
    /// stamping) — the malformed body of the fault test.</summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <returns>A bare producer the caller disposes.</returns>
    public static IProducer<Null, byte[]> Producer(IConfiguration configuration)
    {
        ProducerConfig config = new ProducerConfig()
        {
            BootstrapServers = BootstrapServers(configuration),
            SecurityProtocol = SecurityProtocol.Plaintext
        };

        return new ProducerBuilder<Null, byte[]>(config).Build();
    }

    /// <summary>
    /// Creates a topic capped to a tiny <c>max.message.bytes</c>, so a later oversized produce is
    /// rejected by the broker — the deterministic trigger for the produce-failure test. Awaits the
    /// admin round-trip, so the topic exists before the caller produces to it.
    /// </summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <param name="topic">The topic to create.</param>
    /// <param name="maxMessageBytes">The per-topic message-size cap that makes the produce oversized.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public static async Task CreateCappedTopicAsync(
        IConfiguration configuration,
        string topic,
        int maxMessageBytes,
        CancellationToken cancellationToken
    )
    {
        using IAdminClient admin = Admin(configuration);

        await admin.CreateTopicsAsync(
            new TopicSpecification[]
            {
                new TopicSpecification
                {
                    Name = topic,
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                    Configs = new Dictionary<string, string>
                    {
                        ["max.message.bytes"] = maxMessageBytes.ToString(CultureInfo.InvariantCulture)
                    }
                }
            },
            CreateOptions(_adminTimeout));

        // CreateTopicsAsync completing does not guarantee cancellation observability, so honor the token here.
        cancellationToken.ThrowIfCancellationRequested();
    }

    /// <summary>Sets the <c>max.message.bytes</c> of a topic, and awaits the admin round-trip — the lane that comes
    /// back in the rewind test.</summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <param name="topic">The topic to change.</param>
    /// <param name="maxMessageBytes">The new per-topic message-size cap.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public static async Task SetMaxMessageBytesAsync(
        IConfiguration configuration,
        string topic,
        int maxMessageBytes,
        CancellationToken cancellationToken
    )
    {
        using IAdminClient admin = Admin(configuration);

        await admin.IncrementalAlterConfigsAsync(
            new Dictionary<ConfigResource, List<ConfigEntry>>()
            {
                [new ConfigResource() { Type = ResourceType.Topic, Name = topic }] = new List<ConfigEntry>()
                {
                    new ConfigEntry()
                    {
                        Name = "max.message.bytes",
                        Value = maxMessageBytes.ToString(CultureInfo.InvariantCulture),
                        IncrementalOperation = AlterConfigOpType.Set
                    }
                }
            },
            new IncrementalAlterConfigsOptions() { RequestTimeout = _adminTimeout });

        cancellationToken.ThrowIfCancellationRequested();
    }

    /// <summary>Reads a header's text from a parked delivery — the bus writes the <c>jcm-error-*</c> headers as UTF-8
    /// bytes, so the last value under the key is decoded as UTF-8.</summary>
    /// <param name="result">The parked delivery.</param>
    /// <param name="key">The header key.</param>
    /// <returns>The header text, or <see langword="null"/> when the header is absent.</returns>
    public static string? Header(
        ConsumeResult<Ignore, byte[]> result,
        string key
    )
    {
        if (!result.Message.Headers.TryGetLastBytes(key, out byte[] bytes))
        {
            return null;
        }

        return Encoding.UTF8.GetString(bytes);
    }

    /// <summary>
    /// The topics the broker knows, as name → partition count, read straight from its metadata with a
    /// bare admin client. The provisioning tests assert on this rather than on anything the bus reports,
    /// so what they verify is the broker's own state.
    /// </summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <returns>The broker's topics and how many partitions each has.</returns>
    public static IReadOnlyDictionary<string, int> Topics(IConfiguration configuration)
    {
        using IAdminClient admin = Admin(configuration);

        return admin.GetMetadata(_adminTimeout).Topics
            .ToDictionary(topic => topic.Topic, topic => topic.Partitions.Count);
    }

    /// <summary>Builds a bare admin client against the container; the caller disposes it.</summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <returns>A bare admin client.</returns>
    private static IAdminClient Admin(IConfiguration configuration)
    {
        AdminClientConfig config = new AdminClientConfig()
        {
            BootstrapServers = BootstrapServers(configuration),
            SecurityProtocol = SecurityProtocol.Plaintext
        };

        return new AdminClientBuilder(config).Build();
    }

    /// <summary>The options of a topic creation: the admin round-trip bounded by <paramref name="timeout"/>.</summary>
    /// <param name="timeout">The request and operation window.</param>
    /// <returns>The creation options.</returns>
    private static CreateTopicsOptions CreateOptions(TimeSpan timeout)
        => new CreateTopicsOptions()
        {
            RequestTimeout = timeout,
            OperationTimeout = timeout
        };

    /// <summary>
    /// Every partition of <paramref name="topic"/> at <see cref="Offset.Beginning"/>, read from the broker's
    /// metadata. The topic must exist: the tests create it before the host starts.
    /// </summary>
    /// <param name="configuration">The bus configuration carrying the mapped bootstrap.</param>
    /// <param name="topic">The topic to read.</param>
    /// <returns>The partitions of the topic, each at its first offset.</returns>
    private static List<TopicPartitionOffset> Partitions(
        IConfiguration configuration,
        string topic
    )
    {
        using IAdminClient admin = Admin(configuration);

        TopicMetadata? metadata = admin.GetMetadata(topic, _adminTimeout).Topics
            .SingleOrDefault(candidate => candidate.Topic == topic);

        if (metadata is null || metadata.Error.IsError || metadata.Partitions.Count == 0)
        {
            throw new InvalidOperationException(
                $"The topic '{topic}' has no partitions in the broker's metadata; create it before the host starts.");
        }

        return metadata.Partitions
            .Select(partition => new TopicPartitionOffset(
                topic,
                new Partition(partition.PartitionId),
                Offset.Beginning))
            .ToList();
    }
}
