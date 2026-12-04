using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands;
using JorgeCostaMacia.Bus.Kafka.Domain.Events;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>
/// Collects the topics to create, through <see cref="AddCommand{TCommand}"/> and <see cref="AddEvent{TEvent}"/>,
/// which mirror the producer's mapping calls, so a provisioning map reads like the producer map of the same
/// contracts. <see cref="AdminContext.ProvisionTopics"/> passes one to the program's map and creates what it collected.
/// Each declaration is checked when it is made, so a wrong map fails before the run connects to the broker.
/// </summary>
public sealed class TopicConfigurator
{
    private const int MaxPartitions = 100000;
    private const string ErrorTopicSuffix = ".error";
    private const string FaultTopicSuffix = ".fault";

    private readonly List<Topic> _topics = new List<Topic>();

    /// <summary>Creates an empty configurator; <see cref="AdminContext.ProvisionTopics"/> is the one that creates it.</summary>
    internal TopicConfigurator()
    {
    }

    /// <summary>The declared topics, the park topics included, in the order of their declaration.</summary>
    internal IReadOnlyList<Topic> Topics => _topics;

    /// <summary>Declares a command's topic to create.</summary>
    /// <typeparam name="TCommand">The command type: it mirrors the producer mapping, so both lists read alike.</typeparam>
    /// <param name="topic">The Kafka topic to create.</param>
    /// <param name="partitions">The partition count: <c>-1</c> for the broker's default count, or <c>1</c> to
    /// <c>100000</c>.</param>
    /// <param name="park">Whether to create the park topics too: <c>{topic}.error</c> and <c>{topic}.fault</c>, with
    /// the broker's default partition count. Set it when a service consumes the topic, so a park does not need a
    /// permission to create topics.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">The name is blank, the partition count is out of range, or the
    /// topic is already declared.</exception>
    public TopicConfigurator AddCommand<TCommand>(
        string topic,
        int partitions,
        bool park
    )
        where TCommand : Command
        => AddTopic(topic, partitions, park);

    /// <summary>Declares an event's topic to create.</summary>
    /// <typeparam name="TEvent">The event type: it mirrors the producer mapping, so both lists read alike.</typeparam>
    /// <param name="topic">The Kafka topic to create.</param>
    /// <param name="partitions">The partition count: <c>-1</c> for the broker's default count, or <c>1</c> to
    /// <c>100000</c>.</param>
    /// <param name="park">Whether to create the park topics too: <c>{topic}.error</c> and <c>{topic}.fault</c>, with
    /// the broker's default partition count. Set it when a service subscribes to the topic, so a park does not need
    /// a permission to create topics.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">The name is blank, the partition count is out of range, or the
    /// topic is already declared.</exception>
    public TopicConfigurator AddEvent<TEvent>(
        string topic,
        int partitions,
        bool park
    )
        where TEvent : Event
        => AddTopic(topic, partitions, park);

    /// <summary>Checks a declaration and records the topic, and its park topics when asked.</summary>
    /// <param name="topic">The Kafka topic to create.</param>
    /// <param name="partitions">The partition count (<c>-1</c> = the broker's default).</param>
    /// <param name="park">Whether to record the park topics too.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    private TopicConfigurator AddTopic(
        string topic,
        int partitions,
        bool park
    )
    {
        if (string.IsNullOrWhiteSpace(topic))
        {
            throw new InvalidOperationException("A topic to create has a blank name.");
        }

        // the client rejects any other count, and with it the whole batch of the request.
        if (partitions != -1 && (partitions < 1 || partitions > MaxPartitions))
        {
            throw new InvalidOperationException(
                $"'{topic}' declares {partitions} partitions; use -1 or 1 to {MaxPartitions}.");
        }

        Add(new Topic(topic, partitions));

        if (park)
        {
            Add(new Topic(topic + ErrorTopicSuffix, -1));
            Add(new Topic(topic + FaultTopicSuffix, -1));
        }

        return this;
    }

    /// <summary>Records one topic, rejecting a name that is already declared.</summary>
    /// <param name="topic">The topic.</param>
    private void Add(Topic topic)
    {
        if (_topics.Any(declared => declared.Name == topic.Name))
        {
            throw new InvalidOperationException($"'{topic.Name}' is declared twice as a topic to create.");
        }

        _topics.Add(topic);
    }
}
