using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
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
    public void ReadArguments_TheDryRunArgument_IsTakenOutOfTheConfigurationArguments()
    {
        (bool dryRun, string[] configurationArguments) = AdminInfrastructureContext.ReadArguments(
            new string[] { "--dry-run", "--Bus:Admin:SaslUsername=admin" });

        Assert.True(dryRun);
        Assert.Equal(new string[] { "--Bus:Admin:SaslUsername=admin" }, configurationArguments);
    }
}
