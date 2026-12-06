namespace JorgeCostaMacia.Bus.Kafka.Domain;

/// <summary>
/// How an error handler left a failed delivery — read by the consumer (the orchestrator) after it
/// invokes the handler, since the handler's <c>Handle</c> returns <see cref="System.Threading.Tasks.Task"/>
/// by contract and cannot report it. The consumer acks the delivery on <see cref="Retried"/>,
/// <see cref="Scheduled"/> and <see cref="Parked"/>; it rewinds the delivery to its offset on
/// <see cref="Transient"/>; and it hands the delivery to the fault handler on <see cref="Faulted"/> and
/// <see cref="Unhandled"/> — except an <see cref="Unhandled"/> after the stop's grace period, which it leaves
/// unacked for a redelivery. The fault handler reports its own <see cref="FaultResult"/>.
/// </summary>
internal enum ErrorResult
{
    /// <summary>The handler could not cope and the failure is not transient (a produce the broker refuses) — the
    /// worker escalates the delivery to the fault handler.</summary>
    Unhandled,

    /// <summary>Requeued to the topic's tail for an immediate retry.</summary>
    Retried,

    /// <summary>Parked through the retry scheduler for a delayed retry.</summary>
    Scheduled,

    /// <summary>Parked to the error topic.</summary>
    Parked,

    /// <summary>The delivery's envelope or body is unreadable — the fault handler takes the relay.</summary>
    Faulted,

    /// <summary>The requeue, the schedule or the park failed transiently (a broker that does not answer, a timeout, a
    /// producer that is stopping, a retry store that is down) — the worker rewinds the delivery to its offset and
    /// consumes it again after a backoff, so the delivery does not go to the fault topic.</summary>
    Transient
}
