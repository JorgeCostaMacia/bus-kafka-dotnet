using System.Collections.Concurrent;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;

/// <summary>
/// Shared record of the shutdown tests: the handler writes when it starts, ends or is cancelled, and how long it
/// takes is set here. Registered as a singleton, so the test and the handlers of both hosts share it.
/// </summary>
public sealed class ShutdownProbe
{
    private readonly ConcurrentQueue<string> _events = new ConcurrentQueue<string>();

    /// <summary>How long the handler takes. A test changes it between the two hosts.</summary>
    public TimeSpan Delay { get; set; }

    /// <summary>Completes when the handler starts for the first time.</summary>
    public TaskCompletionSource Started { get; }
        = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>The events in order, as <c>start {payload}</c>, <c>done {payload}</c> or
    /// <c>canceled {payload}</c>.</summary>
    public IReadOnlyCollection<string> Events => _events;

    /// <summary>Records one event.</summary>
    /// <param name="value">The event.</param>
    public void Record(string value) => _events.Enqueue(value);

    /// <summary>The number of times the event was recorded.</summary>
    /// <param name="value">The event.</param>
    /// <returns>How many times it is in <see cref="Events"/>.</returns>
    public int Count(string value) => _events.Count(recorded => recorded == value);
}
