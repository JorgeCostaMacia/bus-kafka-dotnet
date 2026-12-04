namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.IntegrationTests;

/// <summary>
/// The shared signal of the scheduled-retry test with two subscriber groups: one <see cref="RetryProbe"/>
/// per group, so the test can await each group's scheduled retry on its own and count each group's
/// invocations apart. Registered as a singleton so both subscribers and the test share it.
/// </summary>
public sealed class RetryFanoutProbe
{
    /// <summary>The invocations of the first subscriber group.</summary>
    public RetryProbe First { get; } = new RetryProbe();

    /// <summary>The invocations of the second subscriber group.</summary>
    public RetryProbe Second { get; } = new RetryProbe();
}
