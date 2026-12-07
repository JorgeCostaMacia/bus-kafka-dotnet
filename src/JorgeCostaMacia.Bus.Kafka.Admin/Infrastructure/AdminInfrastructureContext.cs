using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The package's wiring: it runs the <see cref="TopicProvisioner"/> over a Confluent.Kafka
/// <see cref="TopicRepository"/>, with the program's configuration and logger.
/// </summary>
internal static class AdminInfrastructureContext
{
    /// <summary>Runs one provisioning over the program's configuration and logger.</summary>
    /// <param name="configuration">The program's configuration, which holds the <c>Bus:Admin</c> section.</param>
    /// <param name="logger">The program's logger, which receives every event of the run.</param>
    /// <param name="admin">Declares the topics to create, with their partition counts.</param>
    /// <returns>The exit code of the run.</returns>
    internal static Task<int> ProvisionTopics(
        IConfiguration configuration,
        ILogger logger,
        Action<AdminConfigurator> admin
    )
    {
        TopicProvisioner provisioner = new TopicProvisioner(
            adminClientConfig => new TopicRepository(adminClientConfig, logger),
            logger);

        return provisioner.Provision(configuration, admin);
    }
}
