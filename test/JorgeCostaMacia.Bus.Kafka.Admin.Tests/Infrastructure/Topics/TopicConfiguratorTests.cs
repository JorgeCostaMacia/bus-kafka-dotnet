using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure.Topics;

public sealed class TopicConfiguratorTests
{
    [Fact]
    public void AddCommand_WithAPartitionCount_RecordsItForTheTopic()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders", 5);

        Assert.Equal(new AdminTopic("orders", 5), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddEvent_WithAPartitionCount_RecordsItForTheTopic()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddEvent<TestEvent>("orders.created", 3);

        Assert.Equal(new AdminTopic("orders.created", 3), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddCommand_WithoutPartitions_DefersToTheBrokerDefault()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders");

        Assert.Equal(new AdminTopic("orders", -1), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddEvent_OnATopicAlreadyDeclared_Throws()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders");

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddEvent<TestEvent>("orders"));

        Assert.Contains("orders", exception.Message);
    }
}
