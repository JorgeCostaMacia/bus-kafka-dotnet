using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;

namespace JorgeCostaMacia.Bus.Kafka.Admin;

/// <summary>
/// The entry point of a provisioning program: the console project of a contracts repository calls
/// <see cref="Provision"/> from its <c>Program.cs</c>, and its CI/CD runs it before the services deploy.
/// </summary>
public static class KafkaAdmin
{
    private const string DryRunArgument = "--dry-run";

    /// <summary>
    /// Creates the declared topics that do not exist, leaves the existing ones as they are, writes one line per
    /// topic and a summary to the standard output, and returns the exit code. The <c>Bus:Admin</c> section is
    /// read as a .NET host reads its configuration: <c>appsettings.json</c>, then
    /// <c>appsettings.{DOTNET_ENVIRONMENT}.json</c> (both from the program's folder), then the environment
    /// variables (<c>Bus__Admin__SaslPassword</c>), then the command-line arguments. With
    /// <c>--dry-run</c> it reads the existing topics and reports what it would create, without creating any.
    /// The <c>.error</c> and <c>.fault</c> park topics are never created: they are born on the first park.
    /// </summary>
    /// <param name="args">The program's arguments: <c>--dry-run</c> and configuration overrides.</param>
    /// <param name="admin">Declares the topics to create, with their partition counts.</param>
    /// <param name="cancellationToken">A token to cancel the run.</param>
    /// <returns><c>0</c> when every declared topic was created or existed; <c>1</c> on a configuration or
    /// declaration error, an unreachable broker or a topic that could not be created.</returns>
    public static Task<int> Provision(
        string[] args,
        Action<AdminConfigurator> admin,
        CancellationToken cancellationToken = default
    )
    {
        (bool dryRun, string[] configurationArguments) = ReadArguments(args);
        IConfiguration configuration = BuildConfiguration(configurationArguments, AppContext.BaseDirectory);

        return TopicProvisioner.Provision(
            configuration,
            dryRun,
            admin,
            adminClientConfig => new KafkaTopicAdmin(adminClientConfig),
            Console.Out,
            cancellationToken);
    }

    /// <summary>Takes <c>--dry-run</c> out of the arguments, so the command-line source reads only configuration.</summary>
    /// <param name="args">The program's arguments.</param>
    /// <returns>Whether the run is a dry run, and the other arguments.</returns>
    internal static (bool DryRun, string[] ConfigurationArguments) ReadArguments(string[] args)
        => (args.Contains(DryRunArgument), args.Where(argument => argument != DryRunArgument).ToArray());

    /// <summary>Builds the configuration from the sources of a .NET host, with the program's folder as content root.</summary>
    /// <param name="args">The command-line arguments to read as configuration.</param>
    /// <param name="contentRoot">The folder that holds <c>appsettings.json</c>.</param>
    /// <returns>The program's configuration.</returns>
    internal static IConfiguration BuildConfiguration(
        string[] args,
        string contentRoot
    )
    {
        ConfigurationManager hostConfiguration = new ConfigurationManager();

        // a one-shot run: no file watchers on appsettings.
        hostConfiguration.AddInMemoryCollection(
            new Dictionary<string, string?>() { ["hostBuilder:reloadConfigOnChange"] = "false" });

        HostApplicationBuilder builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings()
        {
            Args = args,
            ContentRootPath = contentRoot,
            Configuration = hostConfiguration
        });

        return builder.Configuration;
    }
}
