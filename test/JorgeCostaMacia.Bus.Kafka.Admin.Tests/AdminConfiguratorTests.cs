using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests;

public sealed class AdminConfiguratorTests
{
    [Fact]
    public void AddCommand_WithAPartitionCount_RecordsItForTheTopic()
    {
        AdminConfigurator configurator = new AdminConfigurator();

        configurator.AddCommand<TestCommand>("orders", 5);

        Assert.Equal(new DeclaredTopic("orders", 5), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddEvent_WithAPartitionCount_RecordsItForTheTopic()
    {
        AdminConfigurator configurator = new AdminConfigurator();

        configurator.AddEvent<TestEvent>("orders.created", 3);

        Assert.Equal(new DeclaredTopic("orders.created", 3), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddCommand_WithoutPartitions_DefersToTheBrokerDefault()
    {
        AdminConfigurator configurator = new AdminConfigurator();

        configurator.AddCommand<TestCommand>("orders");

        Assert.Equal(new DeclaredTopic("orders", -1), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddEvent_OnATopicAlreadyDeclared_Throws()
    {
        AdminConfigurator configurator = new AdminConfigurator();

        configurator.AddCommand<TestCommand>("orders");

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddEvent<TestEvent>("orders"));

        Assert.Contains("orders", exception.Message);
    }
}
