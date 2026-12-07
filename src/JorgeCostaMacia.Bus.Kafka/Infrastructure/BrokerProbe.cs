using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure;

/// <summary>Asks the brokers whether they answer — the way back up for a <see cref="BusHealth"/> that is down.</summary>
internal interface IBrokerProbe
{
    /// <summary>Whether a broker answers a cluster description within the probe's timeout.</summary>
    /// <param name="cancellationToken">A token to cancel the wait.</param>
    /// <returns><see langword="true"/> when a broker answered.</returns>
    Task<bool> Reaches(CancellationToken cancellationToken);
}

/// <summary>
/// The broker probe over the shared producer's connections: a dependent admin client — no connection of its
/// own — describes the cluster. The client sends <em>all brokers down</em> but no signal when they come back,
/// so a health that only traffic set up again would stay down on a service with no traffic; the health
/// check probes while the brokers are not known to be up. A probe after the producer's disposal reports the
/// brokers unreachable.
/// </summary>
internal sealed class BrokerProbe : IBrokerProbe, IDisposable
{
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(5);

    private readonly Producer _producer;
    private readonly Lazy<IAdminClient> _admin;

    /// <summary>Creates the probe over the producer gate, whose client's handle the admin client borrows.</summary>
    /// <param name="producer">The producer gate.</param>
    public BrokerProbe(Producer producer)
    {
        _producer = producer;
        _admin = new Lazy<IAdminClient>(() => new DependentAdminClientBuilder(producer.Handle).Build());
    }

    /// <inheritdoc />
    public async Task<bool> Reaches(CancellationToken cancellationToken)
    {
        if (_producer.IsDisposed)
        {
            return false;
        }

        try
        {
            // the admin client is built outside the gate (the handle takes the gate itself); the request starts
            // under it, so the producer's dispose cannot free the handle in the middle of the start.
            IAdminClient admin = _admin.Value;
            DescribeClusterResult cluster = await _producer
                .Start(() => admin.DescribeClusterAsync(new DescribeClusterOptions { RequestTimeout = _timeout }))
                .WaitAsync(cancellationToken);

            return cluster.Nodes.Count > 0;
        }
        catch (Exception exception) when (exception is KafkaException or ObjectDisposedException)
        {
            return false;
        }
    }

    /// <summary>Disposes the admin client, when a probe created it; the producer's handle stays.</summary>
    public void Dispose()
    {
        if (_admin.IsValueCreated)
        {
            _admin.Value.Dispose();
        }
    }
}
