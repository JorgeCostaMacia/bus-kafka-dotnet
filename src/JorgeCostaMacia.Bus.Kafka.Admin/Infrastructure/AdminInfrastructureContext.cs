using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The package's wiring: it reads the arguments and the configuration as a .NET host does, and runs the
/// <see cref="AdminWorker"/> over a Confluent.Kafka <see cref="Admin"/>, writing to the standard output.
/// </summary>
internal static class AdminInfrastructureContext
{
    private const string DryRunArgument = "--dry-run";

    /// <summary>Runs one provisioning over the program's arguments and configuration.</summary>
    /// <param name="args">The program's arguments: <c>--dry-run</c> and configuration overrides.</param>
    /// <param name="admin">Declares the topics to create, with their partition counts.</param>
    /// <param name="cancellationToken">A token to cancel the run.</param>
    /// <returns>The exit code of the run.</returns>
    internal static Task<int> Provision(
        string[] args,
        Action<AdminConfigurator> admin,
        CancellationToken cancellationToken
    )
    {
        (bool dryRun, string[] configurationArguments) = ReadArguments(args);
        IConfiguration configuration = BuildConfiguration(configurationArguments, AppContext.BaseDirectory);
        AdminWorker worker = new AdminWorker(adminClientConfig => new Admin(adminClientConfig), Console.Out);

        return worker.Provision(configuration, dryRun, admin, cancellationToken);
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
