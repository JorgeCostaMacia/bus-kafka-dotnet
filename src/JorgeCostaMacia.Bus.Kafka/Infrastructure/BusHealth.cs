namespace JorgeCostaMacia.Bus.Kafka.Infrastructure;

/// <summary>
/// The bus's broker-reachability tracker — a container-owned singleton fed by the transport itself:
/// the librdkafka error callbacks flip it down on <c>AllBrokersDown</c> (every producer and consumer
/// connection lost), and a broker-acked produce or a broker probe that answers flips it up. A consumed
/// delivery does not: the client hands out deliveries that it fetched before the brokers went away. It
/// starts not up — the brokers are not reached yet — until the first produce is acked or the first probe
/// answers, and it stamps the UTC instant of each flip, so a health check can report both the state and
/// how long it has held. Thread-safe: the callbacks, the producers and the probe all feed it
/// concurrently, so the flip and its timestamp move together under a lock.
/// </summary>
internal sealed class BusHealth
{
    private readonly object _gate = new object();

    private bool _isUp;
    private bool _reached;
    private DateTime _changedAt = DateTime.UtcNow;

    /// <summary>Whether the brokers are reachable — not until the first acked produce or answered probe, down when
    /// the client reports every broker down, up again on the next acked produce or answered probe.</summary>
    public bool IsUp
    {
        get
        {
            lock (_gate)
            {
                return _isUp;
            }
        }
    }

    /// <summary>The UTC instant of the last state flip — construction time while nothing has flipped it yet.</summary>
    public DateTime ChangedAt
    {
        get
        {
            lock (_gate)
            {
                return _changedAt;
            }
        }
    }

    /// <summary>The state and the instant it last changed, read together.</summary>
    /// <returns>Whether the brokers are reachable, whether the bus has reached them since it started, and the UTC
    /// instant of the last change.</returns>
    public (bool IsUp, bool Reached, DateTime ChangedAt) Snapshot()
    {
        lock (_gate)
        {
            return (_isUp, _reached, _changedAt);
        }
    }

    /// <summary>Reports the brokers reachable — a broker-acked produce or a broker probe that answered; stamps
    /// <see cref="ChangedAt"/> only on an actual flip.</summary>
    public void Up()
    {
        lock (_gate)
        {
            _reached = true;

            if (_isUp)
            {
                return;
            }

            _isUp = true;
            _changedAt = DateTime.UtcNow;
        }
    }

    /// <summary>Reports every broker unreachable — the client's <c>AllBrokersDown</c>; stamps <see cref="ChangedAt"/>
    /// only on an actual flip.</summary>
    public void Down()
    {
        lock (_gate)
        {
            if (!_isUp)
            {
                return;
            }

            _isUp = false;
            _changedAt = DateTime.UtcNow;
        }
    }
}
