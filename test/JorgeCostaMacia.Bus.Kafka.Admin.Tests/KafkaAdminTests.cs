using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests;

/// <summary>
/// The provisioning run over a broker in memory: what it creates, what it leaves alone, the line it writes
/// for each topic and the exit code. The real broker is in <c>TopicProvisioningTests</c> of the integration
/// suite. The class does not run in parallel, because one test sets an environment variable of the process.
/// </summary>
[Collection(nameof(KafkaAdminTests))]
[CollectionDefinition(nameof(KafkaAdminTests), DisableParallelization = true)]
public sealed class KafkaAdminTests
{
    private const string Place = "shop.v1.orders.place.command";
    private const string Placed = "shop.v1.orders.placed.event";
    private const string Cancel = "shop.v1.orders.cancel.command";

    [Fact]
    public async Task Provision_ATopicDeclaredTwice_Returns1AndSendsNoRequest()
    {
        Run run = await Provision(admin => admin
            .AddCommand<TestCommand>(Place, 4)
            .AddCommand<TestCommand>(Place, 4));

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

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4), configuration: values);

        Assert.Equal(1, run.ExitCode);
        Assert.Contains(key, run.Output);
        Assert.False(run.Connected);
    }

    [Fact]
    public void Provision_AnEnvironmentVariable_OverridesAppsettings()
    {
        string contentRoot = Directory.CreateTempSubdirectory("kafka-admin-").FullName;

        try
        {
            File.WriteAllText(
                Path.Combine(contentRoot, "appsettings.json"),
                """{ "Bus": { "Admin": { "BootstrapServers": "kafka:9092", "SaslUsername": "admin", "SaslPassword": "placeholder" } } }""");
            Environment.SetEnvironmentVariable("Bus__Admin__SaslPassword", "secret");

            IConfiguration configuration = KafkaAdmin.BuildConfiguration(Array.Empty<string>(), contentRoot);

            Assert.Equal("secret", AdminConfiguration.Bind(configuration).AdminClientConfig.SaslPassword);
        }
        finally
        {
            Environment.SetEnvironmentVariable("Bus__Admin__SaslPassword", null);
            Directory.Delete(contentRoot, recursive: true);
        }
    }

    [Fact]
    public void Provision_TheDryRunArgument_IsTakenOutOfTheConfigurationArguments()
    {
        (bool dryRun, string[] configurationArguments) = KafkaAdmin.ReadArguments(
            new string[] { "--dry-run", "--Bus:Admin:SaslUsername=admin" });

        Assert.True(dryRun);
        Assert.Equal(new string[] { "--Bus:Admin:SaslUsername=admin" }, configurationArguments);
    }

    [Fact]
    public async Task Provision_AMissingTopic_CreatesItAndWritesTheCreatedLine()
    {
        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4));

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(4, run.Broker.Topics[Place]);
        Assert.Contains($"created {Place} (4 partitions)", run.Lines);
        Assert.True(run.Broker.Disposed);
    }

    [Fact]
    public async Task Provision_AnExistingTopicWithTheDeclaredCount_WritesTheExistsLine()
    {
        TopicAdminFake broker = new TopicAdminFake(topics: new Dictionary<string, int>() { [Place] = 4 });

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4), broker);

        Assert.Equal(0, run.ExitCode);
        Assert.Contains($"exists {Place} (4 partitions)", run.Lines);
        Assert.Empty(broker.CreateRequests);
    }

    [Fact]
    public async Task Provision_AnExistingTopicWithAnotherCount_WarnsAndDoesNotCreate()
    {
        TopicAdminFake broker = new TopicAdminFake(topics: new Dictionary<string, int>() { [Place] = 8 });

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4), broker);

        Assert.Equal(0, run.ExitCode);
        Assert.Equal(8, broker.Topics[Place]);
        Assert.Contains($"exists {Place} (8 partitions, declared 4)", run.Lines);
        Assert.Empty(broker.CreateRequests);
    }

    [Fact]
    public async Task Provision_AnExistingTopicDeclaredWithMinusOne_DoesNotWarn()
    {
        TopicAdminFake broker = new TopicAdminFake(topics: new Dictionary<string, int>() { [Placed] = 8 });

        Run run = await Provision(admin => admin.AddEvent<TestEvent>(Placed), broker);

        Assert.Contains($"exists {Placed} (8 partitions)", run.Lines);
    }

    [Fact]
    public async Task Provision_SixtyMissingTopics_CreatesThemIn25_25_10()
    {
        TopicAdminFake broker = new TopicAdminFake();

        Run run = await Provision(
            admin =>
            {
                for (int index = 0; index < 60; index++)
                {
                    admin.AddCommand<TestCommand>($"shop.v1.topic-{index}.command", 1);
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
        TopicAdminFake broker = new TopicAdminFake();

        await Provision(
            admin => admin
                .AddCommand<TestCommand>(Place, 1)
                .AddCommand<TestCommand>(Cancel, 1),
            broker,
            Values(("Bus:Admin:TopicsBatchSize", "0")));

        Assert.Equal(new int[] { 1, 1 }, broker.CreateRequests.Select(request => request.Count));
    }

    [Fact]
    public async Task Provision_OneTopicFails_CreatesTheOthersAndReturns1()
    {
        TopicAdminFake broker = new TopicAdminFake(
            rejected: new Dictionary<string, string>() { [Cancel] = "Topic name is not allowed" });

        Run run = await Provision(
            admin => admin
                .AddCommand<TestCommand>(Place, 4)
                .AddCommand<TestCommand>(Cancel, 4)
                .AddEvent<TestEvent>(Placed, 4),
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
            admin => admin.AddCommand<TestCommand>(Place, 4),
            new TopicAdminFake(unreachable: true));

        Assert.Equal(1, run.ExitCode);
        Assert.Contains("the broker could not be reached", run.Output);
    }

    [Fact]
    public async Task Provision_AMixedRun_EndsWithTheSummaryLine()
    {
        Dictionary<string, int> existing = Enumerable.Range(0, 5)
            .ToDictionary(index => $"shop.v1.existing-{index}.event", _ => 4);
        TopicAdminFake broker = new TopicAdminFake(topics: existing);

        Run run = await Provision(
            admin =>
            {
                foreach (string topic in existing.Keys)
                {
                    admin.AddEvent<TestEvent>(topic, 4);
                }

                admin.AddCommand<TestCommand>(Place, 4).AddCommand<TestCommand>(Cancel, 4);
            },
            broker);

        Assert.Equal("2 created, 5 existed, 0 failed", run.Lines[^1]);
    }

    [Fact]
    public async Task Provision_DryRun_CreatesNothingAndWritesWouldCreate()
    {
        TopicAdminFake broker = new TopicAdminFake();

        Run run = await Provision(admin => admin.AddCommand<TestCommand>(Place, 4), broker, dryRun: true);

        Assert.Equal(0, run.ExitCode);
        Assert.Empty(broker.CreateRequests);
        Assert.Contains($"would create {Place} (4 partitions)", run.Lines);
        Assert.Equal("1 would be created, 0 existed, 0 failed", run.Lines[^1]);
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
        TopicAdminFake? broker = null,
        Dictionary<string, string?>? configuration = null,
        bool dryRun = false
    )
    {
        TopicAdminFake fake = broker ?? new TopicAdminFake();
        bool connected = false;
        StringWriter output = new StringWriter();

        int exitCode = await TopicProvisioner.Provision(
            new ConfigurationBuilder().AddInMemoryCollection(configuration ?? Values()).Build(),
            dryRun,
            admin,
            _ =>
            {
                connected = true;

                return fake;
            },
            output,
            TestContext.Current.CancellationToken);

        return new Run(exitCode, output.ToString(), fake, connected);
    }

    /// <summary>What one provisioning run returned and wrote.</summary>
    private sealed record Run(int ExitCode, string Output, TopicAdminFake Broker, bool Connected)
    {
        public string[] Lines => Output.Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries);
    }
}
