using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The package's wiring: it reads the configuration as a .NET host does, and runs the
/// <see cref="TopicProvisioner"/> over a Confluent.Kafka <see cref="TopicRepository"/>, writing to the standard output.
/// </summary>
internal static class AdminInfrastructureContext
{
    /// <summary>Runs one provisioning over the program's arguments and configuration.</summary>
    /// <param name="args">The program's arguments: configuration overrides.</param>
    /// <param name="topics">Declares the topics to create, with their partition counts.</param>
    /// <returns>The exit code of the run.</returns>
    internal static Task<int> ProvisionTopics(
        string[] args,
        Action<TopicConfigurator> topics
    ) => ProvisionTopics(args, AppContext.BaseDirectory, Console.Out, topics);

    /// <summary>Runs one provisioning, with the content root and the output given.</summary>
    /// <param name="args">The program's arguments: configuration overrides.</param>
    /// <param name="contentRoot">The folder that holds <c>appsettings.json</c>.</param>
    /// <param name="output">Where the lines go.</param>
    /// <param name="topics">Declares the topics to create, with their partition counts.</param>
    /// <returns>The exit code of the run.</returns>
    internal static async Task<int> ProvisionTopics(
        string[] args,
        string contentRoot,
        TextWriter output,
        Action<TopicConfigurator> topics
    )
    {
        IConfiguration configuration;

        try
        {
            configuration = BuildConfiguration(args, contentRoot);
        }
        catch (Exception exception)
        {
            // a malformed appsettings.json or command line is one line and exit code 1, as every other failure.
            await output.WriteLineAsync($"failed: the configuration could not be read: {exception.Message}");

            return 1;
        }

        TopicProvisioner provisioner = new TopicProvisioner(
            adminClientConfig => new TopicRepository(adminClientConfig),
            output);

        return await provisioner.Provision(configuration, topics);
    }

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
