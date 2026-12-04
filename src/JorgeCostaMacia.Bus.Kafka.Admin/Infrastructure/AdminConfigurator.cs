using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands;
using JorgeCostaMacia.Bus.Kafka.Domain.Events;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// Collects the topics to create, through <see cref="AddCommand{TCommand}"/> and <see cref="AddEvent{TEvent}"/>,
/// which mirror the producer's mapping calls, so a provisioning map reads like the producer map of the same
/// contracts. <see cref="AdminContext.Provision"/> passes one to the program's map and creates what it collected.
/// </summary>
public sealed class AdminConfigurator
{
    private readonly List<AdminTopic> _topics = new List<AdminTopic>();

    /// <summary>Creates an empty configurator; <see cref="AdminContext.Provision"/> is the one that creates it.</summary>
    internal AdminConfigurator()
    {
    }

    /// <summary>The declared topics, in the order of their declaration.</summary>
    internal IReadOnlyList<AdminTopic> Topics => _topics;

    /// <summary>Declares a command's topic to create.</summary>
    /// <typeparam name="TCommand">The command type: it mirrors the producer mapping, so both lists read alike.</typeparam>
    /// <param name="topic">The Kafka topic to create.</param>
    /// <param name="partitions">The partition count; <c>-1</c> (the default) takes the broker's default count.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">The topic is already declared.</exception>
    public AdminConfigurator AddCommand<TCommand>(
        string topic,
        int partitions = -1
    )
        where TCommand : Command
        => AddTopic(topic, partitions);

    /// <summary>Declares an event's topic to create.</summary>
    /// <typeparam name="TEvent">The event type: it mirrors the producer mapping, so both lists read alike.</typeparam>
    /// <param name="topic">The Kafka topic to create.</param>
    /// <param name="partitions">The partition count; <c>-1</c> (the default) takes the broker's default count.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">The topic is already declared.</exception>
    public AdminConfigurator AddEvent<TEvent>(
        string topic,
        int partitions = -1
    )
        where TEvent : Event
        => AddTopic(topic, partitions);

    /// <summary>Records a topic and its partition count, rejecting duplicates.</summary>
    /// <param name="topic">The Kafka topic to create.</param>
    /// <param name="partitions">The partition count (<c>-1</c> = the broker's default).</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    private AdminConfigurator AddTopic(
        string topic,
        int partitions
    )
    {
        if (_topics.Any(declared => declared.Name == topic))
        {
            throw new InvalidOperationException($"'{topic}' is declared twice as a topic to create.");
        }

        _topics.Add(new AdminTopic(topic, partitions));

        return this;
    }
}
