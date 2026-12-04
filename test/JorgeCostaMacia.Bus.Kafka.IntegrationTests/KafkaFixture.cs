using System.Globalization;
using Microsoft.Extensions.Configuration;
using Testcontainers.Kafka;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// The shared Kafka broker for the integration suite: boots one ephemeral, single-broker
/// <see cref="KafkaContainer"/> from a pinned image, exposes its bootstrap endpoint, and disposes it
/// (stop + remove) when the fixture tears down. Shared across a test class as an
/// <see cref="IClassFixture{TFixture}"/> so the broker starts once, not once per test.
/// </summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    // The default image of the Testcontainers.Kafka 4.17.0 module (its obsolete KafkaBuilder.KafkaImage);
    // the module bakes the advertised-listener wiring for it, so pin exactly this rather than a floating tag.
    private const string KafkaImage = "confluentinc/cp-kafka:7.5.12";

    private readonly KafkaContainer _container = new KafkaBuilder(KafkaImage)
        .Build();

    /// <summary>Starts the container, pulling the image on first use.</summary>
    public ValueTask InitializeAsync()
        => new ValueTask(_container.StartAsync(TestContext.Current.CancellationToken));

    /// <summary>Stops and removes the container.</summary>
    public ValueTask DisposeAsync()
        => _container.DisposeAsync();

    /// <summary>
    /// Freezes the broker (Docker pause) so it stops answering while keeping its mapped port — the chaos
    /// tests use this to simulate a broker outage mid-load without the port remapping a stop/start would
    /// cause. Pair every pause with an <see cref="UnpauseAsync"/>.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public Task PauseAsync(CancellationToken cancellationToken)
        => _container.PauseAsync(cancellationToken);

    /// <summary>Thaws the broker (Docker unpause) so it answers again on the same mapped port.</summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public Task UnpauseAsync(CancellationToken cancellationToken)
        => _container.UnpauseAsync(cancellationToken);

    /// <summary>
    /// Builds the bus configuration for the running container's <c>Bus:Producer</c> and
    /// <c>Bus:Consumer</c> sections: the mapped bootstrap endpoint with <c>SecurityProtocol</c> forced
    /// to <c>Plaintext</c> — the container speaks plain, unauthenticated Kafka while the bus defaults to
    /// <c>SaslSsl</c> + SCRAM, so the integration config must downgrade the protocol and point at the
    /// mapped bootstrap address. The <c>SaslUsername</c>/<c>SaslPassword</c> are dummy values present
    /// only to satisfy the bus's required-field validation; under <c>Plaintext</c> librdkafka never
    /// sends them (SASL is inert), so their contents are irrelevant.
    /// <para>
    /// The <c>Bus:Admin</c> section carries the same mapped bootstrap, so a test can opt into topic
    /// provisioning by passing an <c>admin</c> configurator; the section is inert for the tests that do not.
    /// </para>
    /// </summary>
    /// <param name="topicsBatchSize">How many topics the admin worker creates per request; omitted leaves the default
    /// (25).</param>
    /// <returns>An in-memory configuration carrying the <c>Bus:Producer</c>, <c>Bus:Consumer</c> and <c>Bus:Admin</c>
    /// keys.</returns>
    public IConfiguration BuildConfiguration(int? topicsBatchSize = null)
    {
        // GetBootstrapAddress() returns a UriBuilder string (PLAINTEXT://host:port); librdkafka's
        // bootstrap.servers wants a bare host:port list, so take the authority.
        string bootstrapServers = new Uri(_container.GetBootstrapAddress()).Authority;

        Dictionary<string, string?> settings = new Dictionary<string, string?>()
        {
            ["Bus:Producer:BootstrapServers"] = bootstrapServers,
            ["Bus:Producer:SecurityProtocol"] = "Plaintext",
            ["Bus:Producer:SaslUsername"] = "test",
            ["Bus:Producer:SaslPassword"] = "test",
            ["Bus:Consumer:BootstrapServers"] = bootstrapServers,
            ["Bus:Consumer:SecurityProtocol"] = "Plaintext",
            ["Bus:Consumer:SaslUsername"] = "test",
            ["Bus:Consumer:SaslPassword"] = "test",
            ["Bus:Admin:BootstrapServers"] = bootstrapServers,
            ["Bus:Admin:SecurityProtocol"] = "Plaintext",
            ["Bus:Admin:SaslUsername"] = "test",
            ["Bus:Admin:SaslPassword"] = "test"
        };

        if (topicsBatchSize is int batchSize)
        {
            settings["Bus:Admin:TopicsBatchSize"] = batchSize.ToString(CultureInfo.InvariantCulture);
        }

        return new ConfigurationBuilder()
            .AddInMemoryCollection(settings)
            .Build();
    }
}
