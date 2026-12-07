using JorgeCostaMacia.Bus.Kafka.Domain.Commands;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;

/// <summary>
/// A handler for <see cref="ParkingCommand"/> that always throws an exception whose message has
/// <see cref="MessageLength"/> characters. The error record that holds it is larger than the broker accepts, so the
/// bus must park it cut.
/// </summary>
public sealed class OversizedErrorCommandHandler : CommandHandler<ParkingCommand>
{
    /// <summary>The length of the exception message: about 2 MB, above the 1 MB that the broker accepts.</summary>
    public const int MessageLength = 2_000_000;

    /// <summary>Always throws the oversized exception.</summary>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public override Task Handle(
        CommandContext<ParkingCommand> context,
        CancellationToken cancellationToken = default
    )
        => throw new InvalidOperationException(new string('x', MessageLength));
}
