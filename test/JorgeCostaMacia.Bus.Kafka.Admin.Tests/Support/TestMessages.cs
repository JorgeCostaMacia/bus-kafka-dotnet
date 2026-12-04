using JorgeCostaMacia.Bus.Kafka.Domain.Commands;
using JorgeCostaMacia.Bus.Kafka.Domain.Events;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

/// <summary>A command type for the declarations: provisioning reads only its topic, never the message.</summary>
internal sealed record TestCommand : Command
{
    public TestCommand() : base(null, null, null, null)
    {
    }
}

/// <summary>An event type for the declarations: provisioning reads only its topic, never the message.</summary>
internal sealed record TestEvent : Event
{
    public TestEvent() : base(null, null, null, null)
    {
    }
}
