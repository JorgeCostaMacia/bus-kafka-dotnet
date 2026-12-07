using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Configuration;
using Serilog.Events;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure;

/// <summary>
/// The run reads only the configuration that the program passes. The class does not run in parallel, because one
/// test writes an <c>appsettings.json</c> to the folder of the test program.
/// </summary>
[Collection(nameof(AdminInfrastructureContextTests))]
[CollectionDefinition(nameof(AdminInfrastructureContextTests), DisableParallelization = true)]
public sealed class AdminInfrastructureContextTests
{
    [Fact]
    public async Task ProvisionTopics_AnAppsettingsThatWasNotPassed_Returns1AndNamesBusAdmin()
    {
        // before 9.0.0 the package read the appsettings.json of the program's folder by itself.
        string appsettings = Path.Combine(AppContext.BaseDirectory, "appsettings.json");
        Assert.False(File.Exists(appsettings), $"The test program already has '{appsettings}'.");
        using CapturingLogger logs = new CapturingLogger();

        try
        {
            File.WriteAllText(
                appsettings,
                """{ "Bus": { "Admin": { "BootstrapServers": "kafka:9092", "SaslUsername": "admin", "SaslPassword": "secret" } } }""");

            int exitCode = await AdminInfrastructureContext.ProvisionTopics(
                new ConfigurationBuilder().Build(),
                logs,
                admin => admin.AddCommand<TestCommand>("orders", 3, park: false));

            LogEvent failed = Assert.Single(logs.Events);

            Assert.Equal(1, exitCode);
            Assert.Equal("ProvisionFailed", failed.MessageTemplate.Text);
            Assert.Equal("'Bus:Admin' is null.", CapturingLogger.Scalar(failed, "Reason"));
        }
        finally
        {
            File.Delete(appsettings);
        }
    }
}
