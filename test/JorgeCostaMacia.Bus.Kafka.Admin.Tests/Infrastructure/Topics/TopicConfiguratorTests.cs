using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure.Topics;

public sealed class TopicConfiguratorTests
{
    [Fact]
    public void AddCommand_WithAPartitionCount_RecordsItForTheTopic()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders", 5, park: false);

        Assert.Equal(new Topic("orders", 5), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddEvent_WithAPartitionCount_RecordsItForTheTopic()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddEvent<TestEvent>("orders.created", 3, park: false);

        Assert.Equal(new Topic("orders.created", 3), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddCommand_MinusOne_DefersToTheBrokerDefault()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders", -1, park: false);

        Assert.Equal(new Topic("orders", -1), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddCommand_WithPark_RecordsTheParkTopicsWithTheBrokerDefault()
    {
        // the park topics take the default count: a parked message is read by a person, not by a group.
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders", 6, park: true);

        Assert.Equal(
            new Topic[] { new Topic("orders", 6), new Topic("orders.error", -1), new Topic("orders.fault", -1) },
            configurator.Topics);
    }

    [Fact]
    public void AddEvent_WithPark_RecordsTheParkTopicsWithTheBrokerDefault()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddEvent<TestEvent>("orders.created", 3, park: true);

        Assert.Equal(
            new Topic[]
            {
                new Topic("orders.created", 3),
                new Topic("orders.created.error", -1),
                new Topic("orders.created.fault", -1)
            },
            configurator.Topics);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-2)]
    [InlineData(100001)]
    public void AddCommand_APartitionCountOutOfRange_Throws(int partitions)
    {
        // the client would reject it, and with it every other topic of the same request.
        TopicConfigurator configurator = new TopicConfigurator();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddCommand<TestCommand>("orders", partitions, park: false));

        Assert.Equal($"'orders' declares {partitions} partitions; use -1 or 1 to 100000.", exception.Message);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(100000)]
    public void AddCommand_ThePartitionCountLimits_AreAccepted(int partitions)
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders", partitions, park: false);

        Assert.Equal(partitions, Assert.Single(configurator.Topics).Partitions);
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    public void AddEvent_ABlankName_Throws(string topic)
    {
        TopicConfigurator configurator = new TopicConfigurator();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddEvent<TestEvent>(topic, 3, park: false));

        Assert.Equal("A topic to create has a blank name.", exception.Message);
    }

    [Fact]
    public void AddEvent_OnATopicAlreadyDeclared_Throws()
    {
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders", -1, park: false);

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddEvent<TestEvent>("orders", -1, park: false));

        Assert.Contains("orders", exception.Message);
    }

    [Fact]
    public void AddCommand_ATopicNamedAsAParkTopic_Throws()
    {
        // the park names count as declared: a topic named like one would be created twice.
        TopicConfigurator configurator = new TopicConfigurator();

        configurator.AddCommand<TestCommand>("orders", 3, park: true);

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddCommand<TestCommand>("orders.error", 3, park: false));

        Assert.Equal("'orders.error' is declared twice as a topic to create.", exception.Message);
    }
}
