namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The provisioning defaults that an <see cref="AdminConfiguration"/> falls back to for the values that the
/// <c>Bus:Admin</c> section does not set. The security settings fall back to the producer defaults, where the
/// connection defaults live.
/// </summary>
internal static class AdminConfigurationDefaults
{
    /// <summary>
    /// How many topics are created per request. Default: <c>25</c>. The declared topics are created in batches
    /// instead of one request for all of them, so provisioning many new topics does not spike the controller on
    /// a small cluster.
    /// </summary>
    public const int TopicsBatchSize = 25;
}
