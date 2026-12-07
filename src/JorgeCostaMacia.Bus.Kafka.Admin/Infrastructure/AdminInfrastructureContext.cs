using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The package's wiring: it runs the <see cref="TopicProvisioner"/> over a Confluent.Kafka
/// <see cref="TopicRepository"/>, with the program's configuration, writing to the standard output.
/// </summary>
internal static class AdminInfrastructureContext
{
    /// <summary>Runs one provisioning over the program's configuration.</summary>
    /// <param name="configuration">The program's configuration, which holds the <c>Bus:Admin</c> section.</param>
    /// <param name="admin">Declares the topics to create, with their partition counts.</param>
    /// <returns>The exit code of the run.</returns>
    internal static Task<int> ProvisionTopics(
        IConfiguration configuration,
        Action<AdminConfigurator> admin
    ) => ProvisionTopics(configuration, Console.Out, admin);

    /// <summary>Runs one provisioning, with the output given.</summary>
    /// <param name="configuration">The program's configuration, which holds the <c>Bus:Admin</c> section.</param>
    /// <param name="output">Where the lines go.</param>
    /// <param name="admin">Declares the topics to create, with their partition counts.</param>
    /// <returns>The exit code of the run.</returns>
    internal static Task<int> ProvisionTopics(
        IConfiguration configuration,
        TextWriter output,
        Action<AdminConfigurator> admin
    )
    {
        TopicProvisioner provisioner = new TopicProvisioner(
            adminClientConfig => new TopicRepository(adminClientConfig),
            output);

        return provisioner.Provision(configuration, admin);
    }
}
