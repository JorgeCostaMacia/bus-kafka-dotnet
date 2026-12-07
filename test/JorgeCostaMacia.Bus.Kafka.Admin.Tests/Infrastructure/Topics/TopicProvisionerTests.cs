using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure.Topics;

/// <summary>
/// The provisioning run over a broker in memory: what it creates, what it leaves alone, the line it writes
/// for each topic and the exit code. The real broker is in <c>TopicProvisioningTests</c> of the integration
/// suite.
/// </summary>
public sealed class TopicProvisionerTests
{
    private const string Place = "shop.v1.orders.place.command";
    private const string Placed = "shop.v1.orders.placed.event";
    private const string Cancel = "shop.v1.orders.cancel.command";

    [Fact]
    public async Task Provision_ATopicDeclaredTwice_Returns1AndSendsNoRequest()
    {
        Run run = await Provision(topics => topics
            .AddCommand<TestCommand>(Place, 4, park: false)
            .AddCommand<TestCommand>(Place, 4, park: false));

        Assert.Equal(1, run.ExitCode);
        Assert.Contains(Place, run.Output);
        Assert.False(run.Connected);
    }

    [Theory]
    [InlineData("Bus:Admin:BootstrapServers")]
    [InlineData("Bus:Admin:SaslUsername")]
    [InlineData("Bus:Admin:SaslPassword")]
    public async Task Provision_AMissingRequiredValue_Returns1AndNamesTheKey(string key)
    {
        Dictionary<string, string?> values = Values();
        values.Remove(key);

        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false), configuration: values);

        Assert.Equal(1, run.ExitCode);
        Assert.Contains(key, run.Output);
        Assert.False(run.Connected);
    }

    [Fact]
    public async Task Provision_AMissingTopic_CreatesItAndWritesTheCreatedLine()
    {
        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false));

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(4, run.Broker.Topics[Place]);
        Assert.Contains($"created {Place} (4 partitions, replication 1)", run.Lines);
        Assert.True(run.Broker.Disposed);
    }

    [Fact]
    public async Task Provision_AnExistingTopicWithTheDeclaredCount_WritesTheExistsLine()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: new Dictionary<string, int>() { [Place] = 4 });

        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(0, run.ExitCode);
        Assert.Contains($"exists {Place} (4 partitions, replication 1)", run.Lines);
        Assert.Empty(broker.CreateRequests);
    }

    [Fact]
    public async Task Provision_AnExistingTopicWithAnotherCount_WarnsAndDoesNotCreate()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: new Dictionary<string, int>() { [Place] = 8 });

        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(8, broker.Topics[Place]);
        Assert.Contains($"exists {Place} (8 partitions, replication 1, declared 4)", run.Lines);
        Assert.Empty(broker.CreateRequests);
    }

    [Fact]
    public async Task Provision_AnExistingTopicDeclaredWithMinusOne_DoesNotWarn()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: new Dictionary<string, int>() { [Placed] = 8 });

        Run run = await Provision(topics => topics.AddEvent<TestEvent>(Placed, -1, park: false), broker);

        Assert.Contains($"exists {Placed} (8 partitions, replication 1)", run.Lines);
    }

    [Fact]
    public async Task Provision_SixtyMissingTopics_CreatesThemIn25_25_10()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();

        Run run = await Provision(
            topics =>
            {
                for (int index = 0; index < 60; index++)
                {
                    topics.AddCommand<TestCommand>($"shop.v1.topic-{index}.command", 1, park: false);
                }
            },
            broker,
            Values(("Bus:Admin:TopicsBatchSize", "25")));

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(new int[] { 25, 25, 10 }, broker.CreateRequests.Select(request => request.Count));
    }

    [Fact]
    public async Task Provision_ABatchSizeBelowOne_CreatesOneTopicPerRequest()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();

        await Provision(
            topics => topics
                .AddCommand<TestCommand>(Place, 1, park: false)
                .AddCommand<TestCommand>(Cancel, 1, park: false),
            broker,
            Values(("Bus:Admin:TopicsBatchSize", "0")));

        Assert.Equal(new int[] { 1, 1 }, broker.CreateRequests.Select(request => request.Count));
    }

    [Fact]
    public async Task Provision_OneTopicFails_CreatesTheOthersAndReturns1()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(
            rejected: new Dictionary<string, string>() { [Cancel] = "Topic name is not allowed" });

        Run run = await Provision(
            topics => topics
                .AddCommand<TestCommand>(Place, 4, park: false)
                .AddCommand<TestCommand>(Cancel, 4, park: false)
                .AddEvent<TestEvent>(Placed, 4, park: false),
            broker);

        Assert.Equal(1, run.ExitCode);
        Assert.True(broker.Topics.ContainsKey(Place));
        Assert.True(broker.Topics.ContainsKey(Placed));
        Assert.Contains($"failed {Cancel}: Topic name is not allowed", run.Lines);
    }

    [Fact]
    public async Task Provision_AnUnreachableBroker_Returns1()
    {
        Run run = await Provision(
            topics => topics.AddCommand<TestCommand>(Place, 4, park: false),
            new TopicRepositoryFake(unreachable: true));

        Assert.Equal(1, run.ExitCode);
        Assert.Contains("the broker could not be reached", run.Output);
    }

    [Fact]
    public async Task Provision_AMixedRun_EndsWithTheSummaryLine()
    {
        Dictionary<string, int> existing = Enumerable.Range(0, 5)
            .ToDictionary(index => $"shop.v1.existing-{index}.event", _ => 4);
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: existing);

        Run run = await Provision(
            topics =>
            {
                foreach (string topic in existing.Keys)
                {
                    topics.AddEvent<TestEvent>(topic, 4, park: false);
                }

                topics.AddCommand<TestCommand>(Place, 4, park: false).AddCommand<TestCommand>(Cancel, 4, park: false);
            },
            broker);

        Assert.Equal("2 created, 5 existed, 0 failed", run.Lines[^1]);
    }

    [Fact]
    public async Task Provision_ATopicWithPark_CreatesItAndItsParkTopics()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();

        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: true), broker);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(4, broker.Topics[Place]);
        Assert.Equal(-1, broker.Topics[Place + ".error"]);
        Assert.Equal(-1, broker.Topics[Place + ".fault"]);
        Assert.Equal("3 created, 0 existed, 0 failed", run.Lines[^1]);
    }

    [Fact]
    public async Task Provision_APartitionCountOutOfRange_Returns1AndSendsNoRequest()
    {
        // the client would reject the whole batch, the valid topics with it: the map fails before the run connects.
        Run run = await Provision(topics => topics
            .AddCommand<TestCommand>(Place, 4, park: false)
            .AddCommand<TestCommand>(Cancel, -2, park: false));

        Assert.Equal(1, run.ExitCode);
        Assert.Equal($"failed: '{Cancel}' declares -2 partitions; use -1 or 1 to 100000.", Assert.Single(run.Lines));
        Assert.False(run.Connected);
    }

    [Fact]
    public async Task Provision_AMapThatThrows_Returns1WithItsMessage()
    {
        // any failure of the program's own map is one line and exit code 1, not an unhandled exception.
        Run run = await Provision(_ => throw new ArgumentException("bad map"));

        Assert.Equal(1, run.ExitCode);
        Assert.Equal("failed: bad map", Assert.Single(run.Lines));
        Assert.False(run.Connected);
    }

    [Fact]
    public async Task Provision_AClientThatCannotBeBuilt_Returns1()
    {
        StringWriter output = new StringWriter();
        TopicProvisioner provisioner = new TopicProvisioner(
            _ => throw new ArgumentException("Invalid value for configuration property"),
            output);

        int exitCode = await provisioner.Provision(
            new ConfigurationBuilder().AddInMemoryCollection(Values()).Build(),
            topics => topics.AddCommand<TestCommand>(Place, 4, park: false));

        Assert.Equal(1, exitCode);
        Assert.Equal(
            "failed: the admin client could not be built: Invalid value for configuration property",
            output.ToString().TrimEnd());
    }

    [Fact]
    public async Task Provision_RejectedCredentials_Returns1AndSaysSo()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(credentialsRejected: true);

        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(1, run.ExitCode);
        Assert.Equal("failed: the broker rejected the credentials: SASL authentication error", Assert.Single(run.Lines));
        Assert.True(broker.Disposed);
    }

    [Fact]
    public async Task Provision_ReplicationOneOnAClusterOfThreeBrokers_WarnsForEachTopicAndReturns0()
    {
        // the replication factor is the broker's: the run reports it, and warns when one broker loss loses messages.
        TopicRepositoryFake broker = new TopicRepositoryFake(
            topics: new Dictionary<string, int>() { [Placed] = 4 },
            brokers: 3,
            replicationFactor: 1);

        Run run = await Provision(
            topics => topics
                .AddEvent<TestEvent>(Placed, 4, park: false)
                .AddCommand<TestCommand>(Place, 4, park: false),
            broker);

        Assert.Equal(0, run.ExitCode);
        Assert.Contains($"warning {Placed}: replication factor 1 on a cluster of 3 brokers", run.Lines);
        Assert.Contains($"created {Place} (4 partitions, replication 1)", run.Lines);
        Assert.Contains($"warning {Place}: replication factor 1 on a cluster of 3 brokers", run.Lines);
        Assert.Equal("1 created, 1 existed, 0 failed", run.Lines[^1]);
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(3, 3)]
    public async Task Provision_ReplicationThatFitsTheCluster_DoesNotWarn(int brokers, int replicationFactor)
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(brokers: brokers, replicationFactor: replicationFactor);

        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Contains($"created {Place} (4 partitions, replication {replicationFactor})", run.Lines);
        Assert.DoesNotContain(run.Lines, line => line.StartsWith("warning", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Provision_ACreatedTopic_IsReadAgainForItsReplication()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();

        await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(2, broker.Describes);
    }

    [Fact]
    public async Task Provision_AReadThatFailsWithoutAKafkaError_Returns1AndSaysSo()
    {
        // any failure of the read is one line and exit code 1, not an unhandled exception.
        TopicRepositoryFake broker = new TopicRepositoryFake()
        {
            DescribeFailure = new InvalidOperationException("boom")
        };

        Run run = await Provision(topics => topics.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(1, run.ExitCode);
        Assert.Equal("failed: the topics could not be read: boom", Assert.Single(run.Lines));
        Assert.True(broker.Disposed);
    }

    [Fact]
    public async Task Provision_ACreateThatFailsWithoutAKafkaError_FailsTheBatchAndReturns1()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake()
        {
            CreateFailure = new InvalidOperationException("boom")
        };

        Run run = await Provision(
            topics => topics
                .AddCommand<TestCommand>(Place, 4, park: false)
                .AddCommand<TestCommand>(Cancel, 4, park: false),
            broker);

        Assert.Equal(1, run.ExitCode);
        Assert.Contains($"failed {Place}: boom", run.Lines);
        Assert.Contains($"failed {Cancel}: boom", run.Lines);
        Assert.Equal("0 created, 0 existed, 2 failed", run.Lines[^1]);
    }

    private static Dictionary<string, string?> Values(params (string Key, string Value)[] extra)
    {
        Dictionary<string, string?> values = new Dictionary<string, string?>()
        {
            ["Bus:Admin:BootstrapServers"] = "kafka:9092",
            ["Bus:Admin:SaslUsername"] = "admin",
            ["Bus:Admin:SaslPassword"] = "secret"
        };

        foreach ((string key, string value) in extra)
        {
            values[key] = value;
        }

        return values;
    }

    private static async Task<Run> Provision(
        Action<TopicConfigurator> topics,
        TopicRepositoryFake? broker = null,
        Dictionary<string, string?>? configuration = null
    )
    {
        TopicRepositoryFake fake = broker ?? new TopicRepositoryFake();
        bool connected = false;
        StringWriter output = new StringWriter();

        TopicProvisioner provisioner = new TopicProvisioner(
            _ =>
            {
                connected = true;

                return fake;
            },
            output);

        int exitCode = await provisioner.Provision(
            new ConfigurationBuilder().AddInMemoryCollection(configuration ?? Values()).Build(),
            topics);

        return new Run(exitCode, output.ToString(), fake, connected);
    }

    /// <summary>What one provisioning run returned and wrote.</summary>
    private sealed record Run(int ExitCode, string Output, TopicRepositoryFake Broker, bool Connected)
    {
        public string[] Lines => Output.Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries);
    }
}
