using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin;

/// <summary>
/// The package's entry point: the console project of a contracts repository builds its configuration and calls
/// <see cref="ProvisionTopics"/> from its <c>Program.cs</c>, by hand or from its CI/CD before the services deploy.
/// </summary>
public static class AdminContext
{
    /// <summary>
    /// Creates the declared topics that do not exist, leaves the existing ones as they are, writes one line per
    /// topic and a summary to the standard output, and returns the exit code. The <c>Bus:Admin</c> section is read
    /// only from <paramref name="configuration"/>, as <c>AddBusContext</c> reads <c>Bus:Producer</c> and
    /// <c>Bus:Consumer</c>: the program chooses its sources. A topic declared with <c>park</c> also gets its
    /// <c>.error</c> and <c>.fault</c> park topics. Every failure is one <c>failed:</c> line and exit code
    /// <c>1</c>: a rejected credential at once, a broker that does not answer after its timeout.
    /// </summary>
    /// <param name="configuration">The program's configuration, which holds the <c>Bus:Admin</c> section.</param>
    /// <param name="admin">Declares the topics to create, with their partition counts and park topics.</param>
    /// <returns><c>0</c> when every declared topic was created or existed; <c>1</c> on a configuration or
    /// declaration error, a rejected credential, an unreachable broker or a topic that could not be created.</returns>
    public static Task<int> ProvisionTopics(
        IConfiguration configuration,
        Action<AdminConfigurator> admin
    ) => AdminInfrastructureContext.ProvisionTopics(configuration, admin);
}
