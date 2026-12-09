using JorgeCostaMacia.Bus.Kafka.Domain.Commands;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Support;

/// <summary>Command handler double — records the command it received and its token, optionally waits on a gate and
/// optionally fails, to drive the consume loop's success, error and stop paths. When the scope creates it, its
/// disposal can fail too.</summary>
internal sealed class RecordingCommandHandler : CommandHandler<TestCommand>, IAsyncDisposable
{
    private readonly TaskCompletionSource _started = new TaskCompletionSource(
        TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Completes when the handler starts its first delivery.</summary>
    public Task Started => _started.Task;

    /// <summary>When set, the handler waits for it (or for its token) before it returns — a delivery in
    /// flight.</summary>
    public Task? Gate { get; set; }

    /// <summary>The token the loop handed to the handler.</summary>
    public CancellationToken Token { get; private set; }

    /// <summary>The command the loop handed to the handler, or <see langword="null"/> if it never ran.</summary>
    public TestCommand? Received { get; private set; }

    /// <summary>An exception to fail with, or <see langword="null"/> to succeed.</summary>
    public Exception? Failure { get; set; }

    /// <summary>An exception for the disposal to fail with, or <see langword="null"/> to dispose cleanly.</summary>
    public Exception? DisposeFailure { get; set; }

    public ValueTask DisposeAsync() => DisposeFailure is null ? ValueTask.CompletedTask : throw DisposeFailure;

    public override async Task Handle(
        CommandContext<TestCommand> context,
        CancellationToken cancellationToken = default
    )
    {
        Received = context.Message;
        Token = cancellationToken;
        _started.TrySetResult();

        if (Gate is not null)
        {
            await Gate.WaitAsync(cancellationToken);
        }

        if (Failure is not null)
        {
            throw Failure;
        }
    }
}
