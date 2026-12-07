using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Configuration;
using Serilog.Events;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure.Topics;

/// <summary>
/// The provisioning run over a broker in memory: what it creates, what it leaves alone, the event that it logs for
/// each topic, with its level and properties, and the exit code. The real broker is in <c>TopicProvisioningTests</c>
/// of the integration suite.
/// </summary>
public sealed class TopicProvisionerTests
{
    private const string Place = "shop.v1.orders.place.command";
    private const string Placed = "shop.v1.orders.placed.event";
    private const string Cancel = "shop.v1.orders.cancel.command";

    [Fact]
    public async Task Provision_ATopicDeclaredTwice_Returns1AndSendsNoRequest()
    {
        Run run = await Provision(admin => admin
            .AddCommand<TestCommand>(Place, 4, park: false)
            .AddCommand<TestCommand>(Place, 4, park: false));

        Assert.Equal(1, run.ExitCode);
        Assert.Contains(Place, run.FailureReason());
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

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), configuration: values);

        Assert.Equal(1, run.ExitCode);
        Assert.Contains(key, run.FailureReason());
        Assert.False(run.Connected);
    }

    [Fact]
    public async Task Provision_AMissingTopic_CreatesItAndLogsTopicCreated()
    {
        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false));

        LogEvent created = run.Logs.Single("TopicCreated", Place);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(4, run.Broker.Topics[Place]);
        Assert.Equal(LogEventLevel.Information, created.Level);
        Assert.Equal(4, CapturingLogger.Scalar(created, "Partitions"));
        Assert.Equal(1, CapturingLogger.Scalar(created, "ReplicationFactor"));
        Assert.True(run.Broker.Disposed);
    }

    [Fact]
    public async Task Provision_AnExistingTopicWithTheDeclaredCount_LogsTopicExists()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: new Dictionary<string, int>() { [Place] = 4 });

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), broker);

        LogEvent exists = run.Logs.Single("TopicExists", Place);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(LogEventLevel.Information, exists.Level);
        Assert.Equal(4, CapturingLogger.Scalar(exists, "Partitions"));
        Assert.Equal(1, CapturingLogger.Scalar(exists, "ReplicationFactor"));
        Assert.Empty(broker.CreateRequests);
    }

    [Fact]
    public async Task Provision_AnExistingTopicWithAnotherCount_WarnsAndDoesNotCreate()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: new Dictionary<string, int>() { [Place] = 8 });

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), broker);

        LogEvent differs = run.Logs.Single("TopicPartitionsDiffer", Place);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(8, broker.Topics[Place]);
        Assert.Equal(LogEventLevel.Warning, differs.Level);
        Assert.Equal(8, CapturingLogger.Scalar(differs, "Partitions"));
        Assert.Equal(4, CapturingLogger.Scalar(differs, "DeclaredPartitions"));
        Assert.Empty(broker.CreateRequests);
    }

    [Fact]
    public async Task Provision_AnExistingTopicDeclaredWithMinusOne_DoesNotWarn()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: new Dictionary<string, int>() { [Placed] = 8 });

        Run run = await Provision(admin => admin.AddEvent<TestEvent>(Placed, -1, park: false), broker);

        Assert.Equal(8, CapturingLogger.Scalar(run.Logs.Single("TopicExists", Placed), "Partitions"));
        Assert.DoesNotContain("TopicPartitionsDiffer", run.Logs.Messages);
    }

    [Fact]
    public async Task Provision_SixtyMissingTopics_CreatesThemIn25_25_10()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();

        Run run = await Provision(
            admin =>
            {
                for (int index = 0; index < 60; index++)
                {
                    admin.AddCommand<TestCommand>($"shop.v1.topic-{index}.command", 1, park: false);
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
            admin => admin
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
            admin => admin
                .AddCommand<TestCommand>(Place, 4, park: false)
                .AddCommand<TestCommand>(Cancel, 4, park: false)
                .AddEvent<TestEvent>(Placed, 4, park: false),
            broker);

        LogEvent failed = run.Logs.Single("TopicFailed", Cancel);

        Assert.Equal(1, run.ExitCode);
        Assert.True(broker.Topics.ContainsKey(Place));
        Assert.True(broker.Topics.ContainsKey(Placed));
        Assert.Equal(LogEventLevel.Error, failed.Level);
        Assert.Equal("Topic name is not allowed", CapturingLogger.Scalar(failed, "Reason"));
    }

    [Fact]
    public async Task Provision_AnUnreachableBroker_Returns1()
    {
        Run run = await Provision(
            admin => admin.AddCommand<TestCommand>(Place, 4, park: false),
            new TopicRepositoryFake(unreachable: true));

        Assert.Equal(1, run.ExitCode);
        Assert.StartsWith("the broker could not be reached", run.FailureReason());
    }

    [Fact]
    public async Task Provision_AMixedRun_EndsWithProvisionCompleted()
    {
        Dictionary<string, int> existing = Enumerable.Range(0, 5)
            .ToDictionary(index => $"shop.v1.existing-{index}.event", _ => 4);
        TopicRepositoryFake broker = new TopicRepositoryFake(topics: existing);

        Run run = await Provision(
            admin =>
            {
                foreach (string topic in existing.Keys)
                {
                    admin.AddEvent<TestEvent>(topic, 4, park: false);
                }

                admin.AddCommand<TestCommand>(Place, 4, park: false).AddCommand<TestCommand>(Cancel, 4, park: false);
            },
            broker);

        run.AssertCompleted(LogEventLevel.Information, created: 2, existed: 5, failed: 0);
    }

    [Fact]
    public async Task Provision_ATopicWithPark_CreatesItAndItsParkTopics()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: true), broker);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(4, broker.Topics[Place]);
        Assert.Equal(-1, broker.Topics[Place + ".error"]);
        Assert.Equal(-1, broker.Topics[Place + ".fault"]);
        run.AssertCompleted(LogEventLevel.Information, created: 3, existed: 0, failed: 0);
    }

    [Fact]
    public async Task Provision_APartitionCountOutOfRange_Returns1AndSendsNoRequest()
    {
        // the client would reject the whole batch, the valid topics with it: the map fails before the run connects.
        Run run = await Provision(admin => admin
            .AddCommand<TestCommand>(Place, 4, park: false)
            .AddCommand<TestCommand>(Cancel, -2, park: false));

        Assert.Equal(1, run.ExitCode);
        Assert.Equal($"'{Cancel}' declares -2 partitions; use -1 or 1 to 100000.", run.OnlyFailureReason());
        Assert.False(run.Connected);
    }

    [Fact]
    public async Task Provision_AMapThatThrows_Returns1WithItsMessage()
    {
        // any failure of the program's own map is one error and exit code 1, not an unhandled exception.
        Run run = await Provision(_ => throw new ArgumentException("bad map"));

        Assert.Equal(1, run.ExitCode);
        Assert.Equal("bad map", run.OnlyFailureReason());
        Assert.False(run.Connected);
    }

    [Fact]
    public async Task Provision_AClientThatCannotBeBuilt_Returns1()
    {
        using CapturingLogger logs = new CapturingLogger();
        TopicProvisioner provisioner = new TopicProvisioner(
            _ => throw new ArgumentException("Invalid value for configuration property"),
            logs);

        int exitCode = await provisioner.Provision(
            new ConfigurationBuilder().AddInMemoryCollection(Values()).Build(),
            admin => admin.AddCommand<TestCommand>(Place, 4, park: false));

        Assert.Equal(1, exitCode);
        Assert.Equal(
            "the admin client could not be built: Invalid value for configuration property",
            CapturingLogger.Scalar(Assert.Single(logs.Events), "Reason"));
    }

    [Fact]
    public async Task Provision_RejectedCredentials_Returns1AndSaysSo()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(credentialsRejected: true);

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(1, run.ExitCode);
        Assert.Equal("the broker rejected the credentials: SASL authentication error", run.OnlyFailureReason());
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
            admin => admin
                .AddEvent<TestEvent>(Placed, 4, park: false)
                .AddCommand<TestCommand>(Place, 4, park: false),
            broker);

        LogEvent low = run.Logs.Single("TopicReplicationLow", Placed);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(LogEventLevel.Warning, low.Level);
        Assert.Equal(1, CapturingLogger.Scalar(low, "ReplicationFactor"));
        Assert.Equal(3, CapturingLogger.Scalar(low, "Brokers"));
        Assert.Equal(1, CapturingLogger.Scalar(run.Logs.Single("TopicCreated", Place), "ReplicationFactor"));
        run.Logs.Single("TopicReplicationLow", Place);
        run.AssertCompleted(LogEventLevel.Information, created: 1, existed: 1, failed: 0);
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(3, 3)]
    public async Task Provision_ReplicationThatFitsTheCluster_DoesNotWarn(int brokers, int replicationFactor)
    {
        TopicRepositoryFake broker = new TopicRepositoryFake(brokers: brokers, replicationFactor: replicationFactor);

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(
            replicationFactor,
            CapturingLogger.Scalar(run.Logs.Single("TopicCreated", Place), "ReplicationFactor"));
        Assert.DoesNotContain(run.Logs.Events, logEvent => logEvent.Level >= LogEventLevel.Warning);
    }

    [Fact]
    public async Task Provision_ACreatedTopic_IsReadAgainForItsReplication()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();

        await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(2, broker.Describes);
    }

    [Fact]
    public async Task Provision_ACreatedTopicThatTheReadDoesNotFindYet_LogsWhatItKnows()
    {
        // the declared count of a topic with -1 is not a count: the event leaves it out, as the replication factor.
        TopicRepositoryFake broker = new TopicRepositoryFake() { HidesCreated = true };

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: true), broker);

        LogEvent created = run.Logs.Single("TopicCreated", Place);
        LogEvent error = run.Logs.Single("TopicCreated", Place + ".error");

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(4, CapturingLogger.Scalar(created, "Partitions"));
        Assert.False(created.Properties.ContainsKey("ReplicationFactor"));
        Assert.False(error.Properties.ContainsKey("Partitions"));
        Assert.False(error.Properties.ContainsKey("ReplicationFactor"));
        run.AssertCompleted(LogEventLevel.Information, created: 3, existed: 0, failed: 0);
    }

    [Fact]
    public async Task Provision_ATopicThatAnotherRunCreatedFirst_LogsTopicExistsWithItsNameOnly()
    {
        TopicRepositoryFake broker = new TopicRepositoryFake();
        broker.CreatedByAnotherRun.Add(Place);

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), broker);

        LogEvent exists = run.Logs.Single("TopicExists", Place);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(LogEventLevel.Information, exists.Level);
        Assert.False(exists.Properties.ContainsKey("Partitions"));
        Assert.False(exists.Properties.ContainsKey("ReplicationFactor"));
        run.AssertCompleted(LogEventLevel.Information, created: 0, existed: 1, failed: 0);
    }

    [Fact]
    public async Task Provision_AReadThatFailsWithoutAKafkaError_Returns1AndSaysSo()
    {
        // any failure of the read is one error and exit code 1, not an unhandled exception.
        TopicRepositoryFake broker = new TopicRepositoryFake()
        {
            DescribeFailure = new InvalidOperationException("boom")
        };

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4, park: false), broker);

        Assert.Equal(1, run.ExitCode);
        Assert.Equal("the topics could not be read: boom", run.OnlyFailureReason());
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
            admin => admin
                .AddCommand<TestCommand>(Place, 4, park: false)
                .AddCommand<TestCommand>(Cancel, 4, park: false),
            broker);

        Assert.Equal(1, run.ExitCode);
        Assert.Equal("boom", CapturingLogger.Scalar(run.Logs.Single("TopicFailed", Place), "Reason"));
        Assert.Equal("boom", CapturingLogger.Scalar(run.Logs.Single("TopicFailed", Cancel), "Reason"));
        run.AssertCompleted(LogEventLevel.Warning, created: 0, existed: 0, failed: 2);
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
        Action<AdminConfigurator> admin,
        TopicRepositoryFake? broker = null,
        Dictionary<string, string?>? configuration = null
    )
    {
        TopicRepositoryFake fake = broker ?? new TopicRepositoryFake();
        bool connected = false;
        CapturingLogger logs = new CapturingLogger();

        TopicProvisioner provisioner = new TopicProvisioner(
            _ =>
            {
                connected = true;

                return fake;
            },
            logs);

        int exitCode = await provisioner.Provision(
            new ConfigurationBuilder().AddInMemoryCollection(configuration ?? Values()).Build(),
            admin);

        logs.Dispose();

        return new Run(exitCode, logs, fake, connected);
    }

    /// <summary>What one provisioning run returned and logged.</summary>
    private sealed record Run(int ExitCode, CapturingLogger Logs, TopicRepositoryFake Broker, bool Connected)
    {
        /// <summary>The <c>Reason</c> of the run's <c>ProvisionFailed</c> error.</summary>
        public string FailureReason()
        {
            LogEvent failed = Assert.Single(Logs.Events, logEvent => logEvent.MessageTemplate.Text == "ProvisionFailed");

            Assert.Equal(LogEventLevel.Error, failed.Level);

            return Assert.IsType<string>(CapturingLogger.Scalar(failed, "Reason"));
        }

        /// <summary>The <c>Reason</c> of the <c>ProvisionFailed</c> error, which is the only event of the run.</summary>
        public string OnlyFailureReason()
        {
            Assert.Equal("ProvisionFailed", Assert.Single(Logs.Messages));

            return FailureReason();
        }

        /// <summary>Checks that the last event is <c>ProvisionCompleted</c> with the counts and the level given.</summary>
        public void AssertCompleted(
            LogEventLevel level,
            int created,
            int existed,
            int failed
        )
        {
            LogEvent completed = Logs.Events[^1];

            Assert.Equal("ProvisionCompleted", completed.MessageTemplate.Text);
            Assert.Equal(level, completed.Level);
            Assert.Equal(created, CapturingLogger.Scalar(completed, "Created"));
            Assert.Equal(existed, CapturingLogger.Scalar(completed, "Existed"));
            Assert.Equal(failed, CapturingLogger.Scalar(completed, "Failed"));
        }
    }
}
