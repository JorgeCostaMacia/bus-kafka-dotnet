using JorgeCostaMacia.Bus.Kafka.Domain.Commands;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;

/// <summary>
/// A slow handler for <see cref="IntegrationCommand"/>: it waits <see cref="ShutdownProbe.Delay"/> on its token, and
/// records in the <see cref="ShutdownProbe"/> when it starts, when it ends and when its token cancels it.
/// </summary>
public sealed class ShutdownCommandHandler : CommandHandler<IntegrationCommand>
{
    private readonly ShutdownProbe _probe;

    /// <summary>Takes the shared probe.</summary>
    /// <param name="probe">The probe the handler records in.</param>
    public ShutdownCommandHandler(ShutdownProbe probe)
    {
        _probe = probe;
    }

    /// <summary>Waits the probe's delay, and records the start, the end or the cancellation.</summary>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">The handler's token, cancelled when the stop's grace period runs out.</param>
    public override async Task Handle(
        CommandContext<IntegrationCommand> context,
        CancellationToken cancellationToken = default
    )
    {
        string payload = context.Message.Payload;

        _probe.Record($"start {payload}");
        _probe.Started.TrySetResult();

        try
        {
            await Task.Delay(_probe.Delay, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            _probe.Record($"canceled {payload}");

            throw;
        }

        _probe.Record($"done {payload}");
    }
}
