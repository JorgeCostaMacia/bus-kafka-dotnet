using System.Collections.Frozen;
using Confluent.Kafka;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

/// <summary>
/// Tells a transient park failure from one that the broker refuses for good. A transient failure clears on its
/// own (a broker that does not answer, a leader election, a park topic that is still being created, a timeout,
/// a producer that is stopping): the worker rewinds the delivery and consumes it again, and the delivery does
/// not go to the fault topic. A failure that is not transient (a message too large, a missing authorization)
/// goes on to the fault lane.
/// </summary>
internal static class TransientFailure
{
    /// <summary>The client and broker codes of a produce that can succeed when it is tried again. A delivery error
    /// comes as a <see cref="ProduceException{TKey, TValue}"/> that carries no retriable flag, so the codes are
    /// listed. A frozen set: it is read on every park failure and never changes.</summary>
    private static readonly FrozenSet<ErrorCode> _codes = FrozenSet.Create(
        ErrorCode.Local_MsgTimedOut,
        ErrorCode.Local_QueueFull,
        ErrorCode.Local_TimedOut,
        ErrorCode.Local_Transport,
        ErrorCode.Local_AllBrokersDown,
        ErrorCode.Local_TimedOutQueue,
        ErrorCode.Local_UnknownTopic,
        ErrorCode.Local_Fail,
        ErrorCode.RequestTimedOut,
        ErrorCode.NetworkException,
        ErrorCode.NotEnoughReplicas,
        ErrorCode.NotEnoughReplicasAfterAppend,
        ErrorCode.LeaderNotAvailable,
        ErrorCode.NotLeaderForPartition,
        ErrorCode.BrokerNotAvailable,
        ErrorCode.UnknownTopicOrPart,
        ErrorCode.KafkaStorageError,
        ErrorCode.Unknown);

    /// <summary>Whether the failure is transient: a retriable Kafka exception, a Kafka error with a transient code, a
    /// timeout, or a producer that is disposed because the host stops.</summary>
    /// <param name="exception">The park failure.</param>
    /// <returns><see langword="true"/> when the park can succeed if it is tried again.</returns>
    public static bool Is(Exception exception)
        => exception switch
        {
            KafkaRetriableException => true,
            KafkaException kafka => _codes.Contains(kafka.Error.Code),
            TimeoutException or ObjectDisposedException => true,
            _ => false
        };
}
