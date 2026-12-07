using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Admin.Tests.Support;
using Microsoft.Extensions.Logging;
using Serilog.Events;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Tests.Infrastructure;

public sealed class AdminLoggerTests
{
    [Fact]
    public void KafkaLog_ADebugLogger_LogsTheMessageWithTheClientsSeverity()
    {
        using CapturingLogger logs = new CapturingLogger();

        AdminLogger.KafkaLog(logs, new LogMessage("rdkafka#producer-1", SyslogLevel.Error, "FAIL", "connection refused"));

        LogEvent logEvent = Assert.Single(logs.Events);

        Assert.Equal("KafkaLog", logEvent.MessageTemplate.Text);
        Assert.Equal(LogEventLevel.Debug, logEvent.Level);
        Assert.Equal("rdkafka#producer-1", CapturingLogger.Scalar(logEvent, "KafkaName"));
        Assert.Equal(SyslogLevel.Error, CapturingLogger.Scalar(logEvent, "KafkaLevel"));
        Assert.Equal("FAIL", CapturingLogger.Scalar(logEvent, "KafkaFacility"));
        Assert.Equal("connection refused", CapturingLogger.Scalar(logEvent, "KafkaMessage"));
    }

    [Fact]
    public void KafkaLog_ALoggerWithoutDebug_LogsNothing()
    {
        using CapturingLogger logs = new CapturingLogger(LogLevel.Information);

        AdminLogger.KafkaLog(logs, new LogMessage("rdkafka#producer-1", SyslogLevel.Error, "FAIL", "connection refused"));

        Assert.Empty(logs.Events);
    }
}
