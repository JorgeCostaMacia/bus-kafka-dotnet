using JorgeCostaMacia.Bus.Kafka.Infrastructure;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure;

public sealed class BusHealthTests
{
    [Fact]
    public void Constructor_WithoutArguments_StartsNotUpAndNotReachedStampedAtConstruction()
    {
        // the bus has proved nothing yet: the first check probes the brokers before it says healthy.
        DateTime before = DateTime.UtcNow;

        BusHealth health = new BusHealth();

        (bool isUp, bool reached, DateTime changedAt) = health.Snapshot();
        Assert.False(isUp);
        Assert.False(reached);
        Assert.InRange(changedAt, before, DateTime.UtcNow);
    }

    [Fact]
    public void Down_BeforeTheFirstReach_KeepsItNotReached()
    {
        BusHealth health = new BusHealth();
        DateTime constructedAt = health.ChangedAt;

        health.Down();

        (bool isUp, bool reached, DateTime changedAt) = health.Snapshot();
        Assert.False(isUp);
        Assert.False(reached);
        Assert.Equal(constructedAt, changedAt);
    }

    [Fact]
    public void Up_TheFirstTime_FlipsUpAndMarksTheBrokersReached()
    {
        BusHealth health = new BusHealth();
        DateTime constructedAt = health.ChangedAt;

        health.Up();

        (bool isUp, bool reached, DateTime changedAt) = health.Snapshot();
        Assert.True(isUp);
        Assert.True(reached);
        Assert.True(changedAt >= constructedAt);
    }

    [Fact]
    public void Down_WhileUp_FlipsToDownAndKeepsTheBrokersReached()
    {
        BusHealth health = new BusHealth();
        health.Up();
        DateTime upAt = health.ChangedAt;

        health.Down();

        (bool isUp, bool reached, DateTime changedAt) = health.Snapshot();
        Assert.False(isUp);
        Assert.True(reached);
        Assert.True(changedAt >= upAt);
    }

    [Fact]
    public void Down_AlreadyDown_KeepsTheFirstFlipInstant()
    {
        BusHealth health = new BusHealth();
        health.Up();
        health.Down();
        DateTime flippedAt = health.ChangedAt;

        health.Down();

        Assert.False(health.IsUp);
        Assert.Equal(flippedAt, health.ChangedAt);
    }

    [Fact]
    public void Up_AfterDown_FlipsBackAndStampsTheFlip()
    {
        BusHealth health = new BusHealth();
        health.Up();
        health.Down();
        DateTime downAt = health.ChangedAt;

        health.Up();

        Assert.True(health.IsUp);
        Assert.True(health.ChangedAt >= downAt);
    }

    [Fact]
    public void Up_AlreadyUp_KeepsTheFirstFlipInstant()
    {
        BusHealth health = new BusHealth();
        health.Up();
        DateTime upAt = health.ChangedAt;

        health.Up();

        Assert.True(health.IsUp);
        Assert.Equal(upAt, health.ChangedAt);
    }
}
