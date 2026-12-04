using JorgeCostaMacia.Bus.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// Topic provisioning against a real broker, through the public entry point that a contracts repository calls:
/// <see cref="AdminContext.ProvisionTopics"/> with the connection passed as command-line arguments. Every assertion reads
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
    [Fact]
    public async Task Provision_DeclaredTopics_CreatesEachWithItsPartitionCount()
    {
        string three = Topic();
        string one = Topic();

        int exitCode = await Provision(topics => topics
            .AddCommand<IntegrationCommand>(three, 3)
            .AddCommand<IntegrationCommand>(one, 1));

        IReadOnlyDictionary<string, int> topics = Broker.Topics(_fixture.BuildConfiguration());

        Assert.Equal(0, exitCode);
        Assert.Equal(3, topics[three]);
        Assert.Equal(1, topics[one]);
    }

    /// <summary>A topic declared with <c>-1</c> takes the broker's <c>num.partitions</c>, which is 1 on this broker.</summary>
    [Fact]
    public async Task Provision_MinusOne_TakesTheBrokerDefaultCount()
    {
        string topic = Topic();

        int exitCode = await Provision(topics => topics.AddCommand<IntegrationCommand>(topic));

        Assert.Equal(0, exitCode);
        Assert.Equal(1, Broker.Topics(_fixture.BuildConfiguration())[topic]);
    }

    /// <summary>
    /// A topic that exists is left as it is, even when the declaration asks for another count: the run only warns,
    /// and returns success, since a deploy must not fail on a count that a person changed on purpose.
    /// </summary>
    [Fact]
    public async Task Provision_AnExistingTopicWithAnotherCount_LeavesItAndWarns()
    {
        string topic = Topic();

        await Provision(topics => topics.AddCommand<IntegrationCommand>(topic, 2));
        int exitCode = await Provision(topics => topics.AddCommand<IntegrationCommand>(topic, 7));

        Assert.Equal(0, exitCode);
        Assert.Equal(2, Broker.Topics(_fixture.BuildConfiguration())[topic]);
    }

    /// <summary>
    /// A topic that the broker rejects (0 partitions) fails the run, and the other topic of the same batch is still
    /// created.
    /// </summary>
    [Fact]
    public async Task Provision_ATopicTheBrokerRejects_ReportsItAndReturns1()
    {
        string valid = Topic();
        string invalid = Topic();

        int exitCode = await Provision(topics => topics
            .AddCommand<IntegrationCommand>(valid, 1)
            .AddCommand<IntegrationCommand>(invalid, 0));

        IReadOnlyDictionary<string, int> topics = Broker.Topics(_fixture.BuildConfiguration());

        Assert.Equal(1, exitCode);
        Assert.True(topics.ContainsKey(valid));
        Assert.False(topics.ContainsKey(invalid));
    }

    /// <summary>A dry run reads the broker and creates nothing.</summary>
    [Fact]
    public async Task Provision_DryRun_CreatesNothing()
    {
        string topic = Topic();

        int exitCode = await Provision(topics => topics.AddCommand<IntegrationCommand>(topic, 1), "--dry-run");

        Assert.Equal(0, exitCode);
        Assert.False(Broker.Topics(_fixture.BuildConfiguration()).ContainsKey(topic));
    }

    /// <summary>
    /// The derived park topics are not provisioned. They are born on the first park, which is what makes their
    /// existence a signal that something failed; creating them in advance would erase that.
    /// </summary>
    [Fact]
    public async Task Provision_ADeclaredTopic_DoesNotCreateItsParkTopics()
    {
        string topic = Topic();

        await Provision(topics => topics.AddCommand<IntegrationCommand>(topic, 1));

        IReadOnlyDictionary<string, int> topics = Broker.Topics(_fixture.BuildConfiguration());

        Assert.True(topics.ContainsKey(topic));
        Assert.DoesNotContain($"{topic}.error", topics.Keys);
        Assert.DoesNotContain($"{topic}.fault", topics.Keys);
    }

    /// <summary>Runs the public entry point against the container, with its connection as command-line arguments.</summary>
    /// <param name="admin">The topic declarations.</param>
    /// <param name="extra">More arguments, such as <c>--dry-run</c>.</param>
    /// <returns>The exit code of the run.</returns>
    private Task<int> Provision(
        Action<TopicConfigurator> topics,
        params string[] extra
    )
    {
        string[] connection = new string[]
        {
            $"--Bus:Admin:BootstrapServers={Broker.BootstrapServers(_fixture.BuildConfiguration())}",
            "--Bus:Admin:SecurityProtocol=Plaintext",
            "--Bus:Admin:SaslUsername=test",
            "--Bus:Admin:SaslPassword=test"
        };

        return AdminContext.ProvisionTopics(connection.Concat(extra).ToArray(), topics, TestContext.Current.CancellationToken);
    }

    /// <summary>A topic name unique to this run, so no test's topics can satisfy another's assertions.</summary>
    /// <returns>A fresh topic name.</returns>
    private static string Topic() => $"provisioning-{Guid.NewGuid():N}";
}
