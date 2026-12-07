using Microsoft.Extensions.Logging;
using Serilog;
using Serilog.Core;
using Serilog.Events;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;

/// <summary>
/// An <see cref="Microsoft.Extensions.Logging.ILogger"/> that writes through a Serilog pipeline enriched
/// <c>FromLogContext</c>, as the owner's consoles do, and keeps the events, so a test reads back the message, the
/// level and the properties that the run pushed into the log context.
/// </summary>
internal sealed class CapturingLogger : Microsoft.Extensions.Logging.ILogger, IDisposable
{
    private readonly Logger _serilog;
    private readonly LogLevel _minimumLevel;

    /// <summary>Builds the pipeline: every level, the log context, and a sink that keeps the events.</summary>
    /// <param name="minimumLevel">The lowest level that <see cref="IsEnabled"/> reports as enabled. <see cref="Log"/>
    /// keeps every event that it receives, so a test sees a call that did not check <see cref="IsEnabled"/>.</param>
    public CapturingLogger(LogLevel minimumLevel = LogLevel.Trace)
    {
        _minimumLevel = minimumLevel;
        _serilog = new LoggerConfiguration()
            .MinimumLevel.Verbose()
            .Enrich.FromLogContext()
            .WriteTo.Sink(new Sink(Events))
            .CreateLogger();
    }

    /// <summary>The events written, in order.</summary>
    public List<LogEvent> Events { get; } = new List<LogEvent>();

    /// <summary>The messages written, in order.</summary>
    public List<string> Messages => Events.Select(logEvent => logEvent.MessageTemplate.Text).ToList();

    /// <summary>The value of a property of an event, or <see langword="null"/> when the event does not carry it.</summary>
    /// <param name="logEvent">The event.</param>
    /// <param name="name">The property name.</param>
    /// <returns>The property's value, or <see langword="null"/>.</returns>
    public static object? Scalar(
        LogEvent logEvent,
        string name
    )
        => logEvent.Properties.TryGetValue(name, out LogEventPropertyValue? value) && value is ScalarValue scalar
            ? scalar.Value
            : null;

    /// <summary>The only event with <paramref name="message"/> whose <c>Topic</c> is <paramref name="topic"/>.</summary>
    /// <param name="message">The event's message.</param>
    /// <param name="topic">The event's topic.</param>
    /// <returns>The event.</returns>
    public LogEvent Single(
        string message,
        string topic
    )
        => Assert.Single(
            Events,
            logEvent => logEvent.MessageTemplate.Text == message && Equals(Scalar(logEvent, "Topic"), topic));

    /// <inheritdoc />
    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull
        => null;

    /// <inheritdoc />
    public bool IsEnabled(LogLevel logLevel) => logLevel >= _minimumLevel;

    /// <inheritdoc />
    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter
    )
        => _serilog.Write(Level(logLevel), exception, formatter(state, exception));

    /// <inheritdoc />
    public void Dispose() => _serilog.Dispose();

    /// <summary>The Serilog level of a logging level.</summary>
    private static LogEventLevel Level(LogLevel logLevel) => logLevel switch
    {
        LogLevel.Trace => LogEventLevel.Verbose,
        LogLevel.Debug => LogEventLevel.Debug,
        LogLevel.Information => LogEventLevel.Information,
        LogLevel.Warning => LogEventLevel.Warning,
        LogLevel.Error => LogEventLevel.Error,
        _ => LogEventLevel.Fatal
    };

    /// <summary>Keeps every event in the list that it is given.</summary>
    private sealed class Sink : ILogEventSink
    {
        private readonly List<LogEvent> _events;

        public Sink(List<LogEvent> events)
        {
            _events = events;
        }

        public void Emit(LogEvent logEvent) => _events.Add(logEvent);
    }
}
