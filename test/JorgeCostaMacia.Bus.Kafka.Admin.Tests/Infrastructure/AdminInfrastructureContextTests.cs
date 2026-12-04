using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure;

/// <summary>
/// How the program's arguments and configuration reach the run. The class does not run in parallel, because
/// one test sets an environment variable of the process.
/// </summary>
[Collection(nameof(AdminInfrastructureContextTests))]
[CollectionDefinition(nameof(AdminInfrastructureContextTests), DisableParallelization = true)]
public sealed class AdminInfrastructureContextTests
{
    [Fact]
    public void BuildConfiguration_AnEnvironmentVariable_OverridesAppsettings()
    {
        string contentRoot = Directory.CreateTempSubdirectory("kafka-admin-").FullName;

        try
        {
            File.WriteAllText(
                Path.Combine(contentRoot, "appsettings.json"),
                """{ "Bus": { "Admin": { "BootstrapServers": "kafka:9092", "SaslUsername": "admin", "SaslPassword": "placeholder" } } }""");
            Environment.SetEnvironmentVariable("Bus__Admin__SaslPassword", "secret");

            IConfiguration configuration = AdminInfrastructureContext.BuildConfiguration(Array.Empty<string>(), contentRoot);

            Assert.Equal("secret", AdminConfiguration.Bind(configuration).AdminClientConfig.SaslPassword);
        }
        finally
        {
            Environment.SetEnvironmentVariable("Bus__Admin__SaslPassword", null);
            Directory.Delete(contentRoot, recursive: true);
        }
    }

    [Fact]
    public async Task ProvisionTopics_AMalformedAppsettings_FailsWithOneLineAndExitCode1()
    {
        // a broken file must end the run as every other failure does, not with an unhandled exception.
        string contentRoot = Directory.CreateTempSubdirectory("kafka-admin-").FullName;
        StringWriter output = new StringWriter();

        try
        {
            File.WriteAllText(Path.Combine(contentRoot, "appsettings.json"), "{ not json");

            int exitCode = await AdminInfrastructureContext.ProvisionTopics(
                Array.Empty<string>(),
                contentRoot,
                output,
                topics => topics.AddCommand<TestCommand>("orders", 3, park: false));

            Assert.Equal(1, exitCode);
            Assert.StartsWith("failed: the configuration could not be read: ", output.ToString());
        }
        finally
        {
            Directory.Delete(contentRoot, recursive: true);
        }
    }
}
