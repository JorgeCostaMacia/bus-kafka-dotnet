using JorgeCostaMacia.Bus.Domain.Contexts;

namespace JorgeCostaMacia.Bus.Kafka.Domain.Events.Errors;

/// <summary>
/// The Kafka event context an error handler receives when the handler fails — the
/// delivery's <see cref="EventContext{TEvent}"/> itself (the subscriber already ran, so the event
/// deserializes) extended with the <see cref="IErrorContext{TError}"/> facet carrying the failure.
/// In-process only, never serialized.
/// </summary>
/// <typeparam name="TEvent">The event type.</typeparam>
public sealed record EventErrorContext<TEvent> :
    EventContext<TEvent>,
    IErrorContext<Exception>
    where TEvent : Event
{
    /// <summary>The handler's failure.</summary>
    public Exception Error { get; init; }

    /// <summary>The bytes of the delivery as they arrived — what a retry produces again and the <c>.error</c> record
    /// parks, so a field this consumer does not know is not lost. <see langword="null"/> when the context was built
    /// without them.</summary>
    internal byte[]? Body { get; init; }

    /// <summary>Builds the error context over the failed event, its transport and its failure.</summary>
    /// <param name="message">The event payload.</param>
    /// <param name="transport">The Kafka transport for this delivery.</param>
    /// <param name="error">The handler's failure.</param>
    public EventErrorContext(
        TEvent message,
        Transport transport,
        Exception error
    ) : base(message, transport)
    {
        Error = error;
    }
}
