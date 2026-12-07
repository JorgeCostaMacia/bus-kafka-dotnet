using JorgeCostaMacia.Bus.Kafka.Domain.Commands;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;

/// <summary>Records the name of the thread that the handler starts on — the consumer loop's own thread.</summary>
public sealed class ThreadProbeCommandHandler : CommandHandler<IntegrationCommand>
{
    private readonly TaskCompletionSource<string?> _thread;

    /// <summary>Takes the sink of the thread name.</summary>
    /// <param name="thread">Completed with the name of the thread of the first delivery.</param>
    public ThreadProbeCommandHandler(TaskCompletionSource<string?> thread)
    {
        _thread = thread;
    }

    /// <inheritdoc />
    public override Task Handle(
        CommandContext<IntegrationCommand> context,
        CancellationToken cancellationToken = default
    )
    {
        _thread.TrySetResult(Thread.CurrentThread.Name);

        return Task.CompletedTask;
    }
}
