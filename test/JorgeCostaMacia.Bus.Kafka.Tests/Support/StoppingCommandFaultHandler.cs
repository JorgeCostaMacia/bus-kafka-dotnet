using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Faults;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Support;

/// <summary>
/// Fault handler double that triggers the worker's stop mid-delivery, records whether its token was
/// cancelled by it, and parks — drives the stop of a delivery in flight: the stop cancels the consume,
/// not the park.
/// </summary>
internal sealed class StoppingCommandFaultHandler : CommandFaultHandlerBase<TestCommand, RecordingCommandHandler>
{
    private readonly TaskCompletionSource<Task> _stopping = new TaskCompletionSource<Task>(
        TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Initiates the worker's stop; its task completes when the stop does.</summary>
    public Func<Task>? Stop { get; set; }

    /// <summary>Completes with the in-flight stop task once the handler triggered it.</summary>
    public Task<Task> Stopping => _stopping.Task;

    /// <summary>Whether the token was cancelled once the stop began.</summary>
    public bool Canceled { get; private set; }

    public override Task Handle(
        CommandFaultContext context,
        CancellationToken cancellationToken = default
    )
    {
        _stopping.TrySetResult(Stop?.Invoke() ?? Task.CompletedTask);

        Canceled = cancellationToken.IsCancellationRequested;
        Result = FaultResult.Parked;

        return Task.CompletedTask;
    }
}
