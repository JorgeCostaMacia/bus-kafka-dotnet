using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands;
using JorgeCostaMacia.Bus.Kafka.Domain.Events;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The provisioning side of the bus's configuration, as the producer's and the consumer's configurators are for
/// theirs: it binds its own <see cref="AdminConfiguration"/> from the <c>Bus:Admin</c> section, and collects the
/// topics to create, through <see cref="AddCommand{TCommand}"/> and <see cref="AddEvent{TEvent}"/>, which mirror the
/// producer's mapping calls, so a provisioning map reads like the producer map of the same contracts.
/// <see cref="AdminContext.ProvisionTopics"/> passes one to the program's map and creates what it collected. Each
/// declaration is checked when it is made, so a wrong map fails before the run connects to the broker.
/// </summary>
public sealed class AdminConfigurator
{
    private const int MaxPartitions = 100000;

    // Kafka's own limit on a topic name; a declaration with park leaves room for the longest suffix.
    private const int MaxNameLength = 249;
    private const string ErrorTopicSuffix = ".error";
    private const string FaultTopicSuffix = ".fault";

    private readonly List<Topic> _topics = new List<Topic>();

    /// <summary>Binds the provisioning configuration from the <c>Bus:Admin</c> section;
    /// <see cref="AdminContext.ProvisionTopics"/> is the one that creates it.</summary>
    /// <param name="configuration">The program's configuration.</param>
    /// <exception cref="ArgumentNullException"><paramref name="configuration"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">The <c>Bus:Admin</c> section or one of its required values is
    /// missing.</exception>
    internal AdminConfigurator(IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        AdminConfiguration = AdminConfiguration.Bind(configuration);
    }

    /// <summary>The connection and the batch size, bound from <c>Bus:Admin</c>.</summary>
    internal AdminConfiguration AdminConfiguration { get; }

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
    /// <exception cref="InvalidOperationException">The name is blank or not a valid Kafka topic name, the partition
    /// count is out of range, or the topic is already declared.</exception>
    public AdminConfigurator AddCommand<TCommand>(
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
    /// <exception cref="InvalidOperationException">The name is blank or not a valid Kafka topic name, the partition
    /// count is out of range, or the topic is already declared.</exception>
    public AdminConfigurator AddEvent<TEvent>(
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
    private AdminConfigurator AddTopic(
        string topic,
        int partitions,
        bool park
    )
    {
        if (string.IsNullOrWhiteSpace(topic))
        {
            throw new InvalidOperationException("A topic to create has a blank name.");
        }

        CheckName(topic, park);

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

    /// <summary>
    /// Checks a name against Kafka's rules, which the broker would apply to the whole batch of the request:
    /// ASCII letters, digits, <c>.</c>, <c>_</c> and <c>-</c>, not <c>.</c> or <c>..</c>, and at most 249
    /// characters — the park suffix included when the declaration asks for the park topics.
    /// </summary>
    /// <param name="topic">The Kafka topic.</param>
    /// <param name="park">Whether the park topics are declared too.</param>
    private static void CheckName(
        string topic,
        bool park
    )
    {
        bool valid = topic is not ("." or "..")
            && topic.All(character => char.IsAsciiLetterOrDigit(character) || character is '.' or '_' or '-');

        if (!valid)
        {
            throw new InvalidOperationException(
                $"'{topic}' is not a valid topic name; use ASCII letters, digits, '.', '_' and '-'.");
        }

        int maxLength = park
            ? MaxNameLength - Math.Max(ErrorTopicSuffix.Length, FaultTopicSuffix.Length)
            : MaxNameLength;

        if (topic.Length > maxLength)
        {
            throw new InvalidOperationException(
                $"'{topic}' has {topic.Length} characters; a topic name has at most {maxLength}"
                + (park ? " when its park topics are declared." : "."));
        }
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
