using JorgeCostaMacia.Bus.Kafka.Infrastructure;

namespace JorgeCostaMacia.Bus.Kafka.HealthChecks.Tests.Support;

/// <summary>A broker probe that answers what the test says and counts its calls.</summary>
internal sealed class BrokerProbeFake : IBrokerProbe
{
    /// <summary>Whether a broker answers.</summary>
    public bool Answers { get; set; }

    /// <summary>How many times the check probed.</summary>
    public int Calls { get; private set; }

    public Task<bool> Reaches(CancellationToken cancellationToken)
    {
        Calls++;

        return Task.FromResult(Answers);
    }
}
