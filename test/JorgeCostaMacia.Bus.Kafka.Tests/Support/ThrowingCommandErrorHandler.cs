using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Errors;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Support;

/// <summary>Error handler double that always throws — drives the worker's catch around the error lane (an error
/// handler that fails escalates the delivery to the fault lane).</summary>
internal sealed class ThrowingCommandErrorHandler : CommandErrorHandlerBase<TestCommand, RecordingCommandHandler>
{
    public override Task Handle(
        CommandErrorContext<TestCommand> context,
        CancellationToken cancellationToken = default
    ) => throw new InvalidOperationException("error handler down");
}
