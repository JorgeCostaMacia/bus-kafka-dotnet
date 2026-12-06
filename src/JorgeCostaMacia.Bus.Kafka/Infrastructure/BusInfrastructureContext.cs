using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Kafka;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure;

/// <summary>
/// The package's wiring: it lets the send side map its messages through the
/// <see cref="ProducerConfigurator"/> (which binds <c>Bus:Producer</c> and owns the routing map) and
/// the consume side register its handlers through the <see cref="ConsumerConfigurator"/> (which binds
/// <c>Bus:Consumer</c> and reads that map). The shared Kafka producer (error/log callbacks wired to
/// its logger) is owned by the <see cref="Producer"/> gate, a singleton that every outbound byte goes
/// through and that the container disposes; the raw client is not in the container. The
/// <see cref="Bus"/> — registered only behind <see cref="IBus"/> — and the consumers' handlers both
/// produce through that gate, and the <c>ProducerWorker</c> flushes it at the stop. The worker is
/// registered before the consumers so it stops last: the consumers stop before its final flush. The
/// bus itself is a lazy singleton, built last. The bus is registered once: a second
/// <c>AddBusContext</c> throws.
/// </summary>
internal static class BusInfrastructureContext
{
    /// <summary>
    /// Registers the bus over the application configuration: the producer lambda maps the messages to
    /// topics (its routing map feeds both the bus and the consumers); the optional consumer lambda
    /// registers the handlers — omit it for a send-only service, which then needs no <c>Bus:Consumer</c>
    /// section.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configuration">The application configuration carrying the <c>Bus:Producer</c> section (and
    /// <c>Bus:Consumer</c> when a consumer lambda is supplied).</param>
    /// <param name="producer">Maps the messages this service sends/publishes to their topics.</param>
    /// <param name="consumer">Registers this service's handlers and subscribers, or <see langword="null"/> for a
    /// send-only service.</param>
    /// <returns>The same service collection, to allow method chaining.</returns>
    internal static IServiceCollection AddBusInfrastructureContext(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<ProducerConfigurator> producer,
        Action<ConsumerConfigurator>? consumer = null
    )
    {
        // a second registration would add a second producer, and a second hosted consumer for every handler.
        if (services.Any(service => service.ServiceType == typeof(BusRegistration)))
        {
            throw new InvalidOperationException("AddBusContext is already called; register the bus once.");
        }

        services.AddSingleton<BusRegistration>();

        ProducerConfigurator producerConfigurator = new ProducerConfigurator(configuration);

        producer(producerConfigurator);

        // the broker-reachability tracker that the transport feeds and the health-check package reads, and the
        // probe that the check runs while it is down.
        services.TryAddSingleton<BusHealth>();

        services.AddSingleton(
            provider => new Producer(
                CreateProducer(provider, producerConfigurator.ProducerConfig),
                provider.GetRequiredService<BusHealth>(),
                provider.GetRequiredService<ILogger<Producer>>()));
        services.AddSingleton<IProducer>(provider => provider.GetRequiredService<Producer>());
        services.AddSingleton<IBrokerProbe>(provider => new BrokerProbe(provider.GetRequiredService<Producer>()));
        services.AddHostedService<ProducerWorker>();

        if (consumer is not null)
        {
            ConsumerConfigurator consumerConfigurator = new ConsumerConfigurator(
                services,
                configuration,
                producerConfigurator.Messages);

            consumer(consumerConfigurator);
        }

        services.AddSingleton<IBus>(
            provider => new Bus(provider.GetRequiredService<IProducer>(), producerConfigurator.Messages));

        return services;
    }

    /// <summary>
    /// Creates the shared producer — owned by the <see cref="Producer"/> gate that the bus produces
    /// through — with the error/log callbacks wired to the Kafka client logger.
    /// A fatal error stops the application; every other error the client recovers from on its own —
    /// an <c>AllBrokersDown</c> among them, which additionally flips the reachability tracker down.
    /// </summary>
    private static IProducer<Null, byte[]> CreateProducer(
        IServiceProvider provider,
        ProducerConfig configuration
    )
    {
        ILogger kafkaLogger = provider.GetRequiredService<ILoggerFactory>().CreateLogger(KafkaLogger.Category);
        IHostApplicationLifetime lifetime = provider.GetRequiredService<IHostApplicationLifetime>();
        BusHealth health = provider.GetRequiredService<BusHealth>();

        return new ProducerBuilder<Null, byte[]>(configuration)
            .WithClientCallbacks(kafkaLogger, health, lifetime)
            .Build();
    }

    /// <summary>Marks the service collection where the bus is registered, so that a second registration
    /// throws.</summary>
    private sealed class BusRegistration
    {
    }
}
