using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.Admin;

/// <summary>
/// The package's entry point: the console project of a contracts repository builds its configuration and its
/// logger, and calls <see cref="ProvisionTopics"/> from its <c>Program.cs</c>, by hand or from its CI/CD before the
/// services deploy.
/// </summary>
public static class AdminContext
{
    /// <summary>
    /// Creates the declared topics that do not exist, leaves the existing ones as they are, logs one event per
    /// topic and the counts through <paramref name="logger"/>, and returns the exit code. The <c>Bus:Admin</c>
    /// section is read only from <paramref name="configuration"/>, as <c>AddBusContext</c> reads
    /// <c>Bus:Producer</c> and <c>Bus:Consumer</c>: the program chooses its sources and where its logs go. Each
    /// event is a fixed message with its data as Serilog log context properties, as the transport logs. A topic
    /// declared with <c>park</c> also gets its <c>.error</c> and <c>.fault</c> park topics. Every failure is an
    /// error event and exit code <c>1</c>: a rejected credential at once, a broker that does not answer after its
    /// timeout.
    /// </summary>
    /// <param name="configuration">The program's configuration, which holds the <c>Bus:Admin</c> section.</param>
    /// <param name="logger">The program's logger, for example the <c>ILogger&lt;Program&gt;</c> of the
    /// console.</param>
    /// <param name="admin">Declares the topics to create, with their partition counts and park topics.</param>
    /// <returns><c>0</c> when every declared topic was created or existed; <c>1</c> on a configuration or
    /// declaration error, a rejected credential, an unreachable broker or a topic that could not be created.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configuration"/>, <paramref name="logger"/> or
    /// <paramref name="admin"/> is <see langword="null"/>: an error of the program, not a failure of the
    /// run.</exception>
    public static Task<int> ProvisionTopics(
        IConfiguration configuration,
        ILogger logger,
        Action<AdminConfigurator> admin
    )
    {
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(admin);

        return AdminInfrastructureContext.ProvisionTopics(configuration, logger, admin);
    }
}
