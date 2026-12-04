using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;

/// <summary>
/// A logger provider that watches the log of the host for the messages the bus logs when it cannot park a
/// delivery (<see cref="ParkFailures"/>). The first such entry sets <see cref="Failure"/>, with its category
/// and its exception, so a test that waits for a park can stop at once with the cause, and not wait for its
/// timeout. It also keeps every message (<see cref="Messages"/>), so a test can check that one was never logged.
/// Add it to the host with <c>builder.Logging.AddProvider</c>.
/// </summary>
public sealed class LogCapture : ILoggerProvider
{
    /// <summary>The messages the bus logs when it cannot park a delivery to its error or fault topic.</summary>
    public static readonly IReadOnlyList<string> ParkFailures = new string[]
    {
        "FaultParkFailed",
        "FaultHandlerFailed",
        "ParkingFailed"
    };

    private readonly ConcurrentQueue<string> _messages = new ConcurrentQueue<string>();
    private string? _failure;

    /// <summary>
    /// The first park failure that the bus logged, as its message, its category and its exception, or
    /// <see langword="null"/> when there is none.
    /// </summary>
    public string? Failure => Volatile.Read(ref _failure);

    /// <summary>Every message logged so far, in order.</summary>
    public IReadOnlyCollection<string> Messages => _messages;

    /// <inheritdoc />
    public ILogger CreateLogger(string categoryName) => new CaptureLogger(this, categoryName);

    /// <inheritdoc />
    public void Dispose()
    {
    }

    /// <summary>Records the entry as the failure when it is the first park failure.</summary>
    /// <param name="category">The logger category.</param>
    /// <param name="message">The formatted message.</param>
    /// <param name="exception">The logged exception, or <see langword="null"/>.</param>
    private void Add(
        string category,
        string message,
        Exception? exception
    )
    {
        _messages.Enqueue(message);

        if (ParkFailures.Contains(message))
        {
            Interlocked.CompareExchange(
                ref _failure,
                $"The bus logged '{message}' ({category}): {exception}",
                null);
        }
    }

    /// <summary>The logger of one category: it gives each entry to the provider.</summary>
    private sealed class CaptureLogger : ILogger
    {
        private readonly LogCapture _capture;
        private readonly string _category;

        /// <summary>Creates the logger of <paramref name="category"/>.</summary>
        /// <param name="capture">The provider that watches the entries.</param>
        /// <param name="category">The logger category.</param>
        public CaptureLogger(
            LogCapture capture,
            string category
        )
        {
            _capture = capture;
            _category = category;
        }

        /// <inheritdoc />
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        /// <inheritdoc />
        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        /// <inheritdoc />
        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => _capture.Add(_category, formatter(state, exception), exception);
    }
}
