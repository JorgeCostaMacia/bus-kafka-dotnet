using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests;

/// <summary>
/// A <see langword="null"/> argument is an error of the program, not a failure of the run: it throws before the run
/// starts, and the logger receives nothing.
/// </summary>
public sealed class AdminContextTests
{
    [Fact]
    public async Task ProvisionTopics_ANullConfiguration_Throws()
    {
        using CapturingLogger logs = new CapturingLogger();

        ArgumentNullException exception = await Assert.ThrowsAsync<ArgumentNullException>(
            () => AdminContext.ProvisionTopics(null!, logs, Map));

        Assert.Equal("configuration", exception.ParamName);
        Assert.Empty(logs.Events);
    }

    [Fact]
    public async Task ProvisionTopics_ANullLogger_Throws()
    {
        ArgumentNullException exception = await Assert.ThrowsAsync<ArgumentNullException>(
            () => AdminContext.ProvisionTopics(new ConfigurationBuilder().Build(), null!, Map));

        Assert.Equal("logger", exception.ParamName);
    }

    [Fact]
    public async Task ProvisionTopics_ANullMap_Throws()
    {
        using CapturingLogger logs = new CapturingLogger();

        ArgumentNullException exception = await Assert.ThrowsAsync<ArgumentNullException>(
            () => AdminContext.ProvisionTopics(new ConfigurationBuilder().Build(), logs, null!));

        Assert.Equal("admin", exception.ParamName);
        Assert.Empty(logs.Events);
    }

    private static void Map(AdminConfigurator admin) => admin.AddCommand<TestCommand>("orders", 3, park: false);
}
