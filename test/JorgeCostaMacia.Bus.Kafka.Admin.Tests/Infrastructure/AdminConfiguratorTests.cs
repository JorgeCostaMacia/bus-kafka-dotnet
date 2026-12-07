using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure;

public sealed class AdminConfiguratorTests
{
    [Fact]
    public void AddCommand_WithAPartitionCount_RecordsItForTheTopic()
    {
        AdminConfigurator configurator = Configurator();

        configurator.AddCommand<TestCommand>("orders", 5, park: false);

        Assert.Equal(new Topic("orders", 5), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddEvent_WithAPartitionCount_RecordsItForTheTopic()
    {
        AdminConfigurator configurator = Configurator();

        configurator.AddEvent<TestEvent>("orders.created", 3, park: false);

        Assert.Equal(new Topic("orders.created", 3), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddCommand_MinusOne_DefersToTheBrokerDefault()
    {
        AdminConfigurator configurator = Configurator();

        configurator.AddCommand<TestCommand>("orders", -1, park: false);

        Assert.Equal(new Topic("orders", -1), Assert.Single(configurator.Topics));
    }

    [Fact]
    public void AddCommand_WithPark_RecordsTheParkTopicsWithTheBrokerDefault()
    {
        // the park topics take the default count: a parked message is read by a person, not by a group.
        AdminConfigurator configurator = Configurator();

        configurator.AddCommand<TestCommand>("orders", 6, park: true);

        Assert.Equal(
            new Topic[] { new Topic("orders", 6), new Topic("orders.error", -1), new Topic("orders.fault", -1) },
            configurator.Topics);
    }

    [Fact]
    public void AddEvent_WithPark_RecordsTheParkTopicsWithTheBrokerDefault()
    {
        AdminConfigurator configurator = Configurator();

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
        AdminConfigurator configurator = Configurator();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddCommand<TestCommand>("orders", partitions, park: false));

        Assert.Equal($"'orders' declares {partitions} partitions; use -1 or 1 to 100000.", exception.Message);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(100000)]
    public void AddCommand_ThePartitionCountLimits_AreAccepted(int partitions)
    {
        AdminConfigurator configurator = Configurator();

        configurator.AddCommand<TestCommand>("orders", partitions, park: false);

        Assert.Equal(partitions, Assert.Single(configurator.Topics).Partitions);
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    public void AddEvent_ABlankName_Throws(string topic)
    {
        AdminConfigurator configurator = Configurator();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddEvent<TestEvent>(topic, 3, park: false));

        Assert.Equal("A topic to create has a blank name.", exception.Message);
    }

    [Fact]
    public void AddEvent_OnATopicAlreadyDeclared_Throws()
    {
        AdminConfigurator configurator = Configurator();

        configurator.AddCommand<TestCommand>("orders", -1, park: false);

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddEvent<TestEvent>("orders", -1, park: false));

        Assert.Contains("orders", exception.Message);
    }

    [Fact]
    public void AddCommand_ATopicNamedAsAParkTopic_Throws()
    {
        // the park names count as declared: a topic named like one would be created twice.
        AdminConfigurator configurator = Configurator();

        configurator.AddCommand<TestCommand>("orders", 3, park: true);

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddCommand<TestCommand>("orders.error", 3, park: false));

        Assert.Equal("'orders.error' is declared twice as a topic to create.", exception.Message);
    }

    [Theory]
    [InlineData("orders/placed")]
    [InlineData("orders placed")]
    [InlineData("pedidos.añadidos")]
    [InlineData(".")]
    [InlineData("..")]
    public void AddCommand_AnInvalidName_ThrowsBeforeAnyRequest(string topic)
    {
        // the broker would reject the name, and the whole batch of its request with it.
        AdminConfigurator configurator = Configurator();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => configurator.AddCommand<TestCommand>(topic, 3, park: false));

        Assert.Equal(
            $"'{topic}' is not a valid topic name; use ASCII letters, digits, '.', '_' and '-'.",
            exception.Message);
        Assert.Empty(configurator.Topics);
    }

    [Fact]
    public void AddEvent_ANameOfEveryValidCharacter_IsAccepted()
    {
        AdminConfigurator configurator = Configurator();

        configurator.AddEvent<TestEvent>("Shop_v1.orders-placed.event", 3, park: false);

        Assert.Equal("Shop_v1.orders-placed.event", Assert.Single(configurator.Topics).Name);
    }

    [Theory]
    [InlineData(249, false, true)]
    [InlineData(250, false, false)]
    [InlineData(243, true, true)]
    [InlineData(244, true, false)]
    public void AddCommand_TheNameLengthLimit_LeavesRoomForTheParkSuffix(int length, bool park, bool accepted)
    {
        AdminConfigurator configurator = Configurator();
        string topic = new string('o', length);

        Exception? exception = Record.Exception(() => configurator.AddCommand<TestCommand>(topic, 3, park));

        Assert.Equal(accepted, exception is null);
    }

    [Fact]
    public void Constructor_AConfigurationWithBusAdmin_BindsTheConnection()
    {
        AdminConfigurator configurator = Configurator();

        Assert.Equal("kafka:9092", configurator.AdminConfiguration.AdminClientConfig.BootstrapServers);
        Assert.Equal("secret", configurator.AdminConfiguration.AdminClientConfig.SaslPassword);
    }

    [Fact]
    public void Constructor_AConfigurationWithoutBusAdmin_ThrowsAndNamesTheSection()
    {
        IConfiguration configuration = new ConfigurationBuilder().Build();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new AdminConfigurator(configuration));

        Assert.Equal("'Bus:Admin' is null.", exception.Message);
    }

    private static AdminConfigurator Configurator() => new AdminConfigurator(
        new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>()
            {
                ["Bus:Admin:BootstrapServers"] = "kafka:9092",
                ["Bus:Admin:SaslUsername"] = "admin",
                ["Bus:Admin:SaslPassword"] = "secret"
            })
            .Build());
}
