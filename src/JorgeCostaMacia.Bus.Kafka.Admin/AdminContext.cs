using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

namespace JorgeCostaMacia.Bus.Kafka.Admin;

/// <summary>
/// The package's entry point: the console project of a contracts repository calls <see cref="ProvisionTopics"/> from its
/// <c>Program.cs</c>, and its CI/CD runs it before the services deploy.
/// </summary>
public static class AdminContext
{
    /// <summary>
    /// Creates the declared topics that do not exist, leaves the existing ones as they are, writes one line per
    /// topic and a summary to the standard output, and returns the exit code. The <c>Bus:Admin</c> section is
    /// read as a .NET host reads its configuration: <c>appsettings.json</c>, then
    /// <c>appsettings.{DOTNET_ENVIRONMENT}.json</c> (both from the program's folder), then the environment
    /// variables (<c>Bus__Admin__SaslPassword</c>), then the command-line arguments. A topic declared with
    /// <c>park</c> also gets its <c>.error</c> and <c>.fault</c> park topics. Every failure is one <c>failed:</c>
    /// line and exit code <c>1</c>: a rejected credential at once, a broker that does not answer after its
    /// timeout.
    /// </summary>
    /// <param name="args">The program's arguments: configuration overrides.</param>
    /// <param name="topics">Declares the topics to create, with their partition counts and park topics.</param>
    /// <returns><c>0</c> when every declared topic was created or existed; <c>1</c> on a configuration or
    /// declaration error, a rejected credential, an unreachable broker or a topic that could not be created.</returns>
    public static Task<int> ProvisionTopics(
        string[] args,
        Action<TopicConfigurator> topics
    ) => AdminInfrastructureContext.ProvisionTopics(args, topics);
}
