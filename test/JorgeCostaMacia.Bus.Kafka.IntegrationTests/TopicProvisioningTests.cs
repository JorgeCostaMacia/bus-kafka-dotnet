using JorgeCostaMacia.Bus.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// Topic provisioning against a real broker, through the public entry point that a contracts repository calls:
/// <see cref="AdminContext.ProvisionTopics"/> with the connection in the program's configuration. Every assertion reads
/// the broker's own metadata, not the lines that the run writes; those lines are pinned by the unit tests.
/// </summary>
[Trait("Category", "Integration")]
public sealed class TopicProvisioningTests : IClassFixture<KafkaFixture>
{
    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public TopicProvisioningTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>Each declared topic is created with the partition count it declared.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Provision_DeclaredTopics_CreatesEachWithItsPartitionCount()
    {
        string three = Topic();
        string one = Topic();
        LogCapture logs = new LogCapture();

        int exitCode = await Provision(
            topics => topics
                .AddCommand<IntegrationCommand>(three, 3, park: false)
                .AddCommand<IntegrationCommand>(one, 1, park: false),
            TestContext.Current.CancellationToken,
            logs);

        IReadOnlyDictionary<string, int> topics = Broker.Topics(_fixture.BuildConfiguration());

        Assert.Equal(0, exitCode);
        Assert.Equal(2, logs.Messages.Count(message => message == "TopicCreated"));
        Assert.Equal("ProvisionCompleted", logs.Messages.Last(message => message != "KafkaLog"));
        Assert.Equal(3, topics[three]);
        Assert.Equal(1, topics[one]);
    }

    /// <summary>A topic declared with <c>-1</c> takes the broker's <c>num.partitions</c>, which is 1 on this broker.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Provision_MinusOne_TakesTheBrokerDefaultCount()
    {
        string topic = Topic();

        int exitCode = await Provision(
            topics => topics.AddCommand<IntegrationCommand>(topic, -1, park: false),
            TestContext.Current.CancellationToken);

        Assert.Equal(0, exitCode);
        Assert.Equal(1, Broker.Topics(_fixture.BuildConfiguration())[topic]);
    }

    /// <summary>
    /// A topic that exists is left as it is, even when the declaration asks for another count: the run only warns,
    /// and returns success, since a deploy must not fail on a count that a person changed on purpose.
    /// </summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Provision_AnExistingTopicWithAnotherCount_LeavesItAndWarns()
    {
        string topic = Topic();

        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await Provision(topics => topics.AddCommand<IntegrationCommand>(topic, 2, park: false), cancellationToken);
        int exitCode = await Provision(
            topics => topics.AddCommand<IntegrationCommand>(topic, 7, park: false),
            cancellationToken);

        Assert.Equal(0, exitCode);
        Assert.Equal(2, Broker.Topics(_fixture.BuildConfiguration())[topic]);
    }

    /// <summary>
    /// A topic that the broker rejects (a name that collides with an existing one once '.' and '_' are taken as the
    /// same character) fails the run, and the other topic of the same batch is still created. A name with a
    /// character that Kafka does not allow fails before the run reaches the broker.
    /// </summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Provision_ATopicTheBrokerRejects_ReportsItAndReturns1()
    {
        string valid = Topic();
        string existing = Topic() + ".placed";
        string invalid = existing.Replace('.', '_');

        await Broker.CreateTopicsAsync(
            _fixture.BuildConfiguration(),
            new string[] { existing },
            TestContext.Current.CancellationToken);

        int exitCode = await Provision(
            topics => topics
                .AddCommand<IntegrationCommand>(valid, 1, park: false)
                .AddCommand<IntegrationCommand>(invalid, 1, park: false),
            TestContext.Current.CancellationToken);

        IReadOnlyDictionary<string, int> topics = Broker.Topics(_fixture.BuildConfiguration());

        Assert.Equal(1, exitCode);
        Assert.True(topics.ContainsKey(valid));
        Assert.False(topics.ContainsKey(invalid));
    }

    /// <summary>A topic declared with <c>park</c> gets its <c>.error</c> and <c>.fault</c> park topics too.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Provision_ATopicWithPark_CreatesItsParkTopics()
    {
        string topic = Topic();

        int exitCode = await Provision(
            topics => topics.AddCommand<IntegrationCommand>(topic, 3, park: true),
            TestContext.Current.CancellationToken);

        IReadOnlyDictionary<string, int> topics = Broker.Topics(_fixture.BuildConfiguration());

        Assert.Equal(0, exitCode);
        Assert.Equal(3, topics[topic]);
        Assert.Equal(1, topics[$"{topic}.error"]);
        Assert.Equal(1, topics[$"{topic}.fault"]);
    }

    /// <summary>A topic declared without <c>park</c> gets no park topics.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Provision_ATopicWithoutPark_DoesNotCreateItsParkTopics()
    {
        string topic = Topic();

        await Provision(
            topics => topics.AddCommand<IntegrationCommand>(topic, 1, park: false),
            TestContext.Current.CancellationToken);

        IReadOnlyDictionary<string, int> topics = Broker.Topics(_fixture.BuildConfiguration());

        Assert.True(topics.ContainsKey(topic));
        Assert.DoesNotContain($"{topic}.error", topics.Keys);
        Assert.DoesNotContain($"{topic}.fault", topics.Keys);
    }

    /// <summary>Runs the public entry point against the container, with its connection in the program's
    /// configuration and a logger of the test.</summary>
    /// <param name="admin">The topic declarations.</param>
    /// <param name="cancellationToken">The token of the test: the wait for the run stops when the test times out.</param>
    /// <param name="logs">Keeps the messages of the run, when the test reads them.</param>
    /// <returns>The exit code of the run.</returns>
    private Task<int> Provision(
        Action<AdminConfigurator> admin,
        CancellationToken cancellationToken,
        LogCapture? logs = null
    )
    {
        ILogger logger = (logs ?? new LogCapture()).CreateLogger(nameof(TopicProvisioningTests));

        IConfiguration configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>()
            {
                ["Bus:Admin:BootstrapServers"] = Broker.BootstrapServers(_fixture.BuildConfiguration()),
                ["Bus:Admin:SecurityProtocol"] = "Plaintext",
                ["Bus:Admin:SaslUsername"] = "test",
                ["Bus:Admin:SaslPassword"] = "test"
            })
            .Build();

        return AdminContext.ProvisionTopics(configuration, logger, admin).WaitAsync(cancellationToken);
    }

    /// <summary>A topic name unique to this run, so no test's topics can satisfy another's assertions.</summary>
    /// <returns>A fresh topic name.</returns>
    private static string Topic() => $"provisioning-{Guid.NewGuid():N}";
}
