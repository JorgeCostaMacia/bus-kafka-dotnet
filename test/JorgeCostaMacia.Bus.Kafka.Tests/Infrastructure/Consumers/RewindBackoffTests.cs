using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Consumers;

public sealed class RewindBackoffTests
{
    private static readonly TopicPartition _first = new TopicPartition("orders", new Partition(0));
    private static readonly TopicPartition _second = new TopicPartition("orders", new Partition(1));

    [Fact]
    public void Rewound_InARow_DoublesTheWaitUpTo30Seconds()
    {
        RewindBackoff backoff = new RewindBackoff();

        TimeSpan[] waits = Enumerable.Range(0, 7).Select(_ => backoff.Rewound(_first)).ToArray();

        Assert.Equal(
            new TimeSpan[]
            {
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(2),
                TimeSpan.FromSeconds(4),
                TimeSpan.FromSeconds(8),
                TimeSpan.FromSeconds(16),
                TimeSpan.FromSeconds(30),
                TimeSpan.FromSeconds(30)
            },
            waits);
    }

    [Fact]
    public void Stored_OnAnotherPartition_DoesNotResetTheWait()
    {
        RewindBackoff backoff = new RewindBackoff();

        backoff.Rewound(_first);
        backoff.Rewound(_first);
        backoff.Stored(_second);

        Assert.Equal(TimeSpan.FromSeconds(4), backoff.Rewound(_first));
        Assert.Equal(TimeSpan.FromSeconds(1), backoff.Rewound(_second));
    }

    [Fact]
    public void Stored_OnTheSamePartition_ResetsTheWait()
    {
        RewindBackoff backoff = new RewindBackoff();

        backoff.Rewound(_first);
        backoff.Rewound(_first);
        backoff.Stored(_first);

        Assert.Equal(TimeSpan.FromSeconds(1), backoff.Rewound(_first));
    }

    [Fact]
    public void Rewound_WithAnotherFirstDelay_StartsFromIt()
    {
        RewindBackoff backoff = new RewindBackoff { FirstDelay = TimeSpan.FromMilliseconds(10) };

        Assert.Equal(TimeSpan.FromMilliseconds(10), backoff.Rewound(_first));
        Assert.Equal(TimeSpan.FromMilliseconds(20), backoff.Rewound(_first));
    }
}
