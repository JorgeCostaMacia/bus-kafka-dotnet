using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Consumers;

public sealed class ConsumerConfigurationTests
{
    [Fact]
    public void ConsumerConfig_UnsetValues_ComposeTheGroupWithTheDefaults()
    {
        ConsumerConfig config = new ConsumerConfiguration
        {
            BootstrapServers = "bus:9092",
            SaslUsername = "user",
            SaslPassword = "pass"
        }.ConsumerConfig("orders.handler");

        Assert.Equal("orders.handler", config.GroupId);
        Assert.Equal("bus:9092", config.BootstrapServers);
        Assert.True(config.EnableAutoCommit);
        Assert.False(config.EnableAutoOffsetStore);
        Assert.Equal(5_000, config.AutoCommitIntervalMs);
        Assert.Equal(AutoOffsetReset.Earliest, config.AutoOffsetReset);
        Assert.Equal(PartitionAssignmentStrategy.CooperativeSticky, config.PartitionAssignmentStrategy);
        Assert.Equal(Environment.MachineName, config.GroupInstanceId);
        Assert.False(config.AllowAutoCreateTopics);
        Assert.Equal(500, config.QueuedMinMessages);
        Assert.Equal(1_024, config.QueuedMaxMessagesKbytes);
    }

    [Fact]
    public void ConsumerConfig_SuppliedValues_Win()
    {
        ConsumerConfig config = new ConsumerConfiguration
        {
            BootstrapServers = "bus:9092",
            SaslUsername = "user",
            SaslPassword = "pass",
            AutoOffsetReset = AutoOffsetReset.Latest,
            GroupInstanceId = "instance-1",
            QueuedMinMessages = 10_000,
            QueuedMaxMessagesKbytes = 16_384
        }.ConsumerConfig("orders.handler");

        Assert.Equal(AutoOffsetReset.Latest, config.AutoOffsetReset);
        Assert.Equal("instance-1", config.GroupInstanceId);
        Assert.Equal(10_000, config.QueuedMinMessages);
        Assert.Equal(16_384, config.QueuedMaxMessagesKbytes);
    }

    [Fact]
    public void ConsumerConfig_ASectionWithEnableAutoCommitFalse_StillEnablesAutoCommit()
    {
        IConfiguration configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>()
            {
                ["Bus:Consumer:BootstrapServers"] = "bus:9092",
                ["Bus:Consumer:SaslUsername"] = "user",
                ["Bus:Consumer:SaslPassword"] = "pass",
                ["Bus:Consumer:EnableAutoCommit"] = "false"
            })
            .Build();

        ConsumerConfig config = configuration.GetSection("Bus:Consumer").Get<ConsumerConfiguration>()!
            .ConsumerConfig("orders.handler");

        Assert.True(config.EnableAutoCommit);
    }

    [Fact]
    public void ConsumerConfig_AnEmptyGroupInstanceId_TurnsStaticMembershipOff()
    {
        ConsumerConfig config = new ConsumerConfiguration
        {
            BootstrapServers = "bus:9092",
            SaslUsername = "user",
            SaslPassword = "pass",
            GroupInstanceId = string.Empty
        }.ConsumerConfig("orders.handler");

        Assert.Null(config.GroupInstanceId);
    }

    [Fact]
    public void ToString_AConfiguration_HidesThePassword()
    {
        string text = new ConsumerConfiguration
        {
            BootstrapServers = "bus:9092",
            SaslUsername = "user",
            SaslPassword = "s3cr3t"
        }.ToString();

        Assert.DoesNotContain("s3cr3t", text);
        Assert.Contains("SaslPassword = ***", text);
        Assert.Contains("BootstrapServers = bus:9092", text);
    }
}
