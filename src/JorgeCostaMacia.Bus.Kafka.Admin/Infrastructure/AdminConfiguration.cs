using System.Text;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The provisioning configuration, bound from the <c>Bus:Admin</c> section: the connection and credentials of
/// the admin user that creates the topics. Kept apart from the services' <c>Bus:Producer</c>/<c>Bus:Consumer</c>,
/// so the permission to create topics lives only on the admin user. Unset security settings fall back to the
/// producer defaults when it composes the <see cref="AdminClientConfig"/>.
/// </summary>
internal sealed record AdminConfiguration
{
    private const string AdminSection = "Bus:Admin";

    /// <summary>Comma-separated list of Kafka brokers. Required.</summary>
    public required string BootstrapServers { get; init; }

    /// <summary>SASL username: the admin user with the permission to create and describe topics. Required.</summary>
    public required string SaslUsername { get; init; }

    /// <summary>SASL password. Required.</summary>
    public required string SaslPassword { get; init; }

    /// <summary>Security protocol, or <see langword="null"/> for the producer default (<c>SaslSsl</c>).</summary>
    public SecurityProtocol? SecurityProtocol { get; init; }

    /// <summary>SASL mechanism, or <see langword="null"/> for the producer default (<c>ScramSha512</c>).</summary>
    public SaslMechanism? SaslMechanism { get; init; }

    /// <summary>
    /// How many topics are created per request, or <see langword="null"/> for the default (25). Batches the
    /// creation, so provisioning many topics does not spike the controller on a small cluster.
    /// </summary>
    public int? TopicsBatchSize { get; init; }

    /// <summary>The Kafka admin client configuration: the supplied values, the producer defaults for the rest.</summary>
    public AdminClientConfig AdminClientConfig => new AdminClientConfig()
    {
        BootstrapServers = BootstrapServers,
        SecurityProtocol = SecurityProtocol ?? ProducerConfigurationDefaults.SecurityProtocol,
        SaslMechanism = SaslMechanism ?? ProducerConfigurationDefaults.SaslMechanism,
        SaslUsername = SaslUsername,
        SaslPassword = SaslPassword
    };

    /// <summary>How many topics each request creates: the configured value or the default, and at least one.</summary>
    internal int ResolvedTopicsBatchSize => Math.Max(1, TopicsBatchSize ?? AdminConfigurationDefaults.TopicsBatchSize);

    /// <summary>Binds the <c>Bus:Admin</c> section and checks its required values.</summary>
    /// <param name="configuration">The program's configuration.</param>
    /// <returns>The provisioning configuration.</returns>
    /// <exception cref="InvalidOperationException">The section or one of its required values is missing.</exception>
    internal static AdminConfiguration Bind(IConfiguration configuration)
    {
        AdminConfiguration adminConfiguration = configuration.GetSection(AdminSection).Get<AdminConfiguration>()
            ?? throw new InvalidOperationException($"'{AdminSection}' is null.");

        if (string.IsNullOrWhiteSpace(adminConfiguration.BootstrapServers))
        {
            throw new InvalidOperationException(
                $"'{AdminSection}:{nameof(adminConfiguration.BootstrapServers)}' is null.");
        }

        if (string.IsNullOrWhiteSpace(adminConfiguration.SaslUsername))
        {
            throw new InvalidOperationException($"'{AdminSection}:{nameof(adminConfiguration.SaslUsername)}' is null.");
        }

        if (string.IsNullOrWhiteSpace(adminConfiguration.SaslPassword))
        {
            throw new InvalidOperationException($"'{AdminSection}:{nameof(adminConfiguration.SaslPassword)}' is null.");
        }

        return adminConfiguration;
    }

    /// <summary>Prints the settings with the SASL password hidden, so that a logged configuration does not leak
    /// it.</summary>
    private bool PrintMembers(StringBuilder builder)
    {
        builder.Append(nameof(BootstrapServers)).Append(" = ").Append(BootstrapServers);
        builder.Append(", ").Append(nameof(SaslUsername)).Append(" = ").Append(SaslUsername);
        builder.Append(", ").Append(nameof(SaslPassword)).Append(" = ***");
        builder.Append(", ").Append(nameof(SecurityProtocol)).Append(" = ").Append(SecurityProtocol);
        builder.Append(", ").Append(nameof(SaslMechanism)).Append(" = ").Append(SaslMechanism);
        builder.Append(", ").Append(nameof(TopicsBatchSize)).Append(" = ").Append(TopicsBatchSize);

        return true;
    }
}
