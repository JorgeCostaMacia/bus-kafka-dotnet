using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Errors;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Faults;
using JorgeCostaMacia.Bus.Kafka.Domain.Events;
using JorgeCostaMacia.Bus.Kafka.Domain.Events.Errors;
using JorgeCostaMacia.Bus.Kafka.Domain.Events.Faults;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers;
using JorgeCostaMacia.Bus.Kafka.Tests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using IBus = JorgeCostaMacia.Bus.Kafka.Domain.IBus;

namespace JorgeCostaMacia.Bus.Kafka.Tests;

public sealed class BusContextTests
{
    private sealed class OtherCommandHandler : CommandHandler<TestCommand>
    {
        public override Task Handle(
            CommandContext<TestCommand> context,
            CancellationToken cancellationToken = default
        ) => Task.CompletedTask;
    }

    private sealed class AuditSubscriber : EventSubscriber<TestEvent>
    {
        public override Task Handle(
            EventContext<TestEvent> context,
            CancellationToken cancellationToken = default
        ) => Task.CompletedTask;
    }

    private static IConfiguration Configuration(
        bool producer = true,
        bool consumer = false,
        string? producerBootstrap = "bus:9092",
        string? producerUser = "user",
        string? producerPassword = "pass"
    )
    {
        Dictionary<string, string?> values = new Dictionary<string, string?>();

        if (producer)
        {
            values["Bus:Producer:BootstrapServers"] = producerBootstrap;
            values["Bus:Producer:SaslUsername"] = producerUser;
            values["Bus:Producer:SaslPassword"] = producerPassword;
        }

        if (consumer)
        {
            values["Bus:Consumer:BootstrapServers"] = "bus:9092";
            values["Bus:Consumer:SaslUsername"] = "user";
            values["Bus:Consumer:SaslPassword"] = "pass";
        }

        return new ConfigurationBuilder().AddInMemoryCollection(values).Build();
    }

    [Fact]
    public void AddBusContext_MissingProducerSection_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(producer: false), _ => { }, _ => { }));

        Assert.Contains("Bus:Producer", exception.Message);
    }

    [Fact]
    public void AddBusContext_MissingBootstrapServers_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(producerBootstrap: null), _ => { }, _ => { }));

        Assert.Contains("BootstrapServers", exception.Message);
    }

    [Fact]
    public void AddBusContext_MissingSaslUsername_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(producerUser: null), _ => { }, _ => { }));

        Assert.Contains("SaslUsername", exception.Message);
    }

    [Fact]
    public void AddBusContext_WithoutAConsumer_RegistersOnlyTheSendSide()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(Configuration(), _ => { });

        // the client lives only inside the gate: nothing else can use it after the gate disposed it.
        Assert.Contains(services, e => e.ServiceType == typeof(Producer));
        Assert.DoesNotContain(services, e => e.ServiceType == typeof(IProducer<Null, byte[]>));
        Assert.Contains(services, e => e.ServiceType == typeof(IProducer));
        Assert.Contains(
            services,
            e => e.ServiceType == typeof(IHostedService) && e.ImplementationType == typeof(ProducerWorker));
        Assert.Contains(services, e => e.ServiceType == typeof(IBus));
        Assert.DoesNotContain(services, e => e.ServiceType == typeof(TestCommandHandler));
    }

    [Fact]
    public void AddBusContext_ConsumerSectionWithoutBootstrap_Throws()
    {
        Dictionary<string, string?> values = new Dictionary<string, string?>()
        {
            ["Bus:Producer:BootstrapServers"] = "bus:9092",
            ["Bus:Producer:SaslUsername"] = "user",
            ["Bus:Producer:SaslPassword"] = "pass",
            ["Bus:Consumer:SaslUsername"] = "user"
        };
        IConfiguration configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(configuration, _ => { }, _ => { }));

        Assert.Contains("Bus:Consumer", exception.Message);
    }

    [Fact]
    public void AddBusContext_ConsumerMissingSaslPassword_Throws()
    {
        Dictionary<string, string?> values = new Dictionary<string, string?>()
        {
            ["Bus:Producer:BootstrapServers"] = "bus:9092",
            ["Bus:Producer:SaslUsername"] = "user",
            ["Bus:Producer:SaslPassword"] = "pass",
            ["Bus:Consumer:BootstrapServers"] = "bus:9092",
            ["Bus:Consumer:SaslUsername"] = "user"
        };
        IConfiguration configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(configuration, _ => { }, _ => { }));

        Assert.Contains("SaslPassword", exception.Message);
    }

    [Fact]
    public void AddCommand_DuplicateType_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer
                    .AddCommand<TestCommand>("orders")
                    .AddCommand<TestCommand>("other"),
                _ => { }));

        Assert.Contains(nameof(TestCommand), exception.Message);
    }

    [Fact]
    public void AddEvent_DuplicateType_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer
                    .AddEvent<TestEvent>("orders.created")
                    .AddEvent<TestEvent>("other"),
                _ => { }));

        Assert.Contains(nameof(TestEvent), exception.Message);
    }

    [Fact]
    public void AddCommandHandler_WithoutTheCommandMapped_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(consumer: true),
                _ => { },
                consumer => consumer.AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")));

        Assert.Contains(nameof(TestCommand), exception.Message);
    }

    [Fact]
    public void AddCommandHandler_WithoutConsumerSection_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer.AddCommand<TestCommand>("orders"),
                consumer => consumer.AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")));

        Assert.Contains("Bus:Consumer", exception.Message);
    }

    [Fact]
    public void AddCommandHandler_DuplicateGroupId_Throws()
    {
        // like the message → topic map, the group-id registry rejects duplicates at registration:
        // two consumers sharing a group id also share the machine-name group.instance.id and fence
        // each other out of the group at startup.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(consumer: true),
                producer => producer.AddCommand<TestCommand>("orders").AddEvent<TestEvent>("orders.created"),
                consumer => consumer
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")
                    .AddEventSubscriber<TestEvent, TestEventSubscriber>("orders.handler")));

        Assert.Equal(
            "Consumer group id 'orders.handler' is already registered; give each handler its own group id.",
            exception.Message);
    }

    [Fact]
    public void AddCommandHandler_TheSameHandlerTwice_Throws()
    {
        // the second registration would share the first one's scoped error and fault handlers.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(consumer: true),
                producer => producer.AddCommand<TestCommand>("orders"),
                consumer => consumer
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.other.handler")));

        Assert.Contains("is already registered for", exception.Message);
    }

    [Fact]
    public void AddCommandHandler_ASecondHandlerOfACommand_Throws()
    {
        // a command is an order to one receiver: two handlers would each do it.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(consumer: true),
                producer => producer.AddCommand<TestCommand>("orders"),
                consumer => consumer
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")
                    .AddCommandHandler<TestCommand, OtherCommandHandler>("orders.other.handler")));

        Assert.Contains("already has a handler; a command has one handler.", exception.Message);
    }

    [Fact]
    public void AddEventSubscriber_TwoSubscribersOfAnEvent_RegistersBoth()
    {
        // an event has many subscribers, each with its own group id.
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(
            Configuration(consumer: true),
            producer => producer.AddEvent<TestEvent>("orders.created"),
            consumer => consumer
                .AddEventSubscriber<TestEvent, TestEventSubscriber>("billing.on.orders.created.subscriber")
                .AddEventSubscriber<TestEvent, AuditSubscriber>("audit.on.orders.created.subscriber"));

        Assert.Equal(3, services.Count(e => e.ServiceType == typeof(IHostedService)));
    }

    [Fact]
    public void AddEventSubscriber_TheSameSubscriberTwice_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(consumer: true),
                producer => producer.AddEvent<TestEvent>("orders.created"),
                consumer => consumer
                    .AddEventSubscriber<TestEvent, TestEventSubscriber>("billing.on.orders.created.subscriber")
                    .AddEventSubscriber<TestEvent, TestEventSubscriber>("billing2.on.orders.created.subscriber")));

        Assert.Contains("is already registered for", exception.Message);
    }

    [Fact]
    public void AddBusContext_Twice_Throws()
    {
        // a second call would register a second producer and a second set of workers.
        ServiceCollection services = new ServiceCollection();
        services.AddBusContext(Configuration(), _ => { });

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => services.AddBusContext(Configuration(), _ => { }));

        Assert.Equal("AddBusContext is already called; register the bus once.", exception.Message);
    }

    [Fact]
    public void AddCommandHandler_ForAMappedCommand_RegistersTheHandlerAndItsWorker()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(
            Configuration(consumer: true),
            producer => producer.AddCommand<TestCommand>("orders"),
            consumer => consumer.AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler"));

        ServiceDescriptor handler = Assert.Single(services, e => e.ServiceType == typeof(TestCommandHandler));
        Assert.Equal(ServiceLifetime.Scoped, handler.Lifetime);
        Assert.Equal(2, services.Count(e => e.ServiceType == typeof(IHostedService)));

        ServiceDescriptor errorHandler = Assert.Single(
            services,
            e => e.ServiceType == typeof(CommandErrorHandlerBase<TestCommand, TestCommandHandler>));
        Assert.Equal(ServiceLifetime.Scoped, errorHandler.Lifetime);
        ServiceDescriptor faultHandler = Assert.Single(
            services,
            e => e.ServiceType == typeof(CommandFaultHandlerBase<TestCommand, TestCommandHandler>));
        Assert.Equal(ServiceLifetime.Scoped, faultHandler.Lifetime);
    }

    [Fact]
    public void AddEventSubscriber_ForAMappedEvent_RegistersTheSubscriberAndItsWorker()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(
            Configuration(consumer: true),
            producer => producer.AddEvent<TestEvent>("orders.created"),
            consumer => consumer.AddEventSubscriber<TestEvent, TestEventSubscriber>(
                "billing.on.orders.created.subscriber"));

        Assert.Single(services, e => e.ServiceType == typeof(TestEventSubscriber));
        Assert.Equal(2, services.Count(e => e.ServiceType == typeof(IHostedService)));

        ServiceDescriptor errorHandler = Assert.Single(
            services,
            e => e.ServiceType == typeof(EventErrorHandlerBase<TestEvent, TestEventSubscriber>));
        Assert.Equal(ServiceLifetime.Scoped, errorHandler.Lifetime);
        ServiceDescriptor faultHandler = Assert.Single(
            services,
            e => e.ServiceType == typeof(EventFaultHandlerBase<TestEvent, TestEventSubscriber>));
        Assert.Equal(ServiceLifetime.Scoped, faultHandler.Lifetime);
    }

    [Fact]
    public void AddBusContext_ASendOnlyService_RegistersNoTopicCreatingWorker()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(Configuration(), producer => producer.AddCommand<TestCommand>("orders"));

        ServiceDescriptor hosted = Assert.Single(services, e => e.ServiceType == typeof(IHostedService));
        Assert.Equal(typeof(ProducerWorker), hosted.ImplementationType);
    }

    [Fact]
    public void AddBusContext_MissingSaslPassword_Throws()
    {
        // the producer's three required fields are guarded one by one so the message names the field
        // that is actually missing; bootstrap and username were pinned, the password was not.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(producerPassword: null), _ => { }, _ => { }));

        Assert.Contains("SaslPassword", exception.Message);
    }

    [Fact]
    public void AddBusContext_ConsumerMissingSaslUsername_Throws()
    {
        Dictionary<string, string?> values = new Dictionary<string, string?>()
        {
            ["Bus:Producer:BootstrapServers"] = "bus:9092",
            ["Bus:Producer:SaslUsername"] = "user",
            ["Bus:Producer:SaslPassword"] = "pass",
            ["Bus:Consumer:BootstrapServers"] = "bus:9092",
            ["Bus:Consumer:SaslPassword"] = "pass"
        };
        IConfiguration configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(configuration, _ => { }, _ => { }));

        Assert.Contains("SaslUsername", exception.Message);
    }

    [Fact]
    public void AddEventSubscriber_WithoutTheEventMapped_Throws()
    {
        // the mirror of the command case: subscribing to an event nobody mapped to a topic is a wiring
        // mistake, and the message names the type so it is obvious which map is missing an entry.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(consumer: true),
                _ => { },
                consumer => consumer.AddEventSubscriber<TestEvent, TestEventSubscriber>(
                    "billing.on.orders.created.subscriber")));

        Assert.Contains(nameof(TestEvent), exception.Message);
    }
}
