using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure;

public sealed class AdminConfigurationTests
{
    [Fact]
    public void AdminClientConfig_OnlyRequiredValues_UsesSaslSslAndScramSha512()
    {
        AdminConfiguration configuration = AdminConfiguration.Bind(Required());

        Assert.Equal(SecurityProtocol.SaslSsl, configuration.AdminClientConfig.SecurityProtocol);
        Assert.Equal(SaslMechanism.ScramSha512, configuration.AdminClientConfig.SaslMechanism);
    }

    [Fact]
    public void TopicsBatchSize_WhenUnset_Is25()
    {
        AdminConfiguration configuration = AdminConfiguration.Bind(Required());

        Assert.Equal(25, configuration.ResolvedTopicsBatchSize);
    }

    [Fact]
    public void ToString_TheBoundConfiguration_HidesThePassword()
    {
        string text = AdminConfiguration.Bind(Required()).ToString();

        Assert.DoesNotContain("secret", text);
        Assert.Contains("SaslPassword = ***", text);
        Assert.Contains("SaslUsername = admin", text);
    }

    private static IConfiguration Required()
        => new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>()
            {
                ["Bus:Admin:BootstrapServers"] = "kafka:9092",
                ["Bus:Admin:SaslUsername"] = "admin",
                ["Bus:Admin:SaslPassword"] = "secret"
            })
            .Build();
}
