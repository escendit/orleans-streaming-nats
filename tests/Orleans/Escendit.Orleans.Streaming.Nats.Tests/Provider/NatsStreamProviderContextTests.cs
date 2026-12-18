// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Escendit.Orleans.Streaming.Nats.Provider;
using Microsoft.Extensions.Logging;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamProviderContext"/>.
/// </summary>
public class NatsStreamProviderContextTests
{
    /// <summary>
    /// The context holds the services it was created with.
    /// </summary>
    [Fact]
    public void ContextHoldsItsServices()
    {
        var options = new NatsStreamOptions();
        var streamIdMapper = new DefaultCloudEventStreamIdMapper();
        var formatter = new NatsCloudEventFormatter();
        var timeProvider = new FakeTimeProvider();
        using var loggerFactory = new FakeLoggerFactory();
        var metrics = new NatsStreamingMetrics("nats", options.StreamName, meterFactory: null);

        var context = new NatsStreamProviderContext("nats", options, streamIdMapper, formatter, timeProvider, loggerFactory, metrics);

        Assert.Equal("nats", context.Name);
        Assert.Same(options, context.Options);
        Assert.Same(streamIdMapper, context.StreamIdMapper);
        Assert.Same(formatter, context.Formatter);
        Assert.Same(timeProvider, context.TimeProvider);
        Assert.Same(loggerFactory, context.LoggerFactory);
        Assert.Same(metrics, context.Metrics);
    }

    /// <summary>
    /// The provider name names the adapter and the receivers in their logs, so it can't be empty.
    /// </summary>
    [Fact]
    public void EmptyNameThrows()
    {
        using var loggerFactory = new FakeLoggerFactory();

        Assert.Throws<ArgumentException>(() => new NatsStreamProviderContext(
            string.Empty,
            new NatsStreamOptions(),
            new DefaultCloudEventStreamIdMapper(),
            new NatsCloudEventFormatter(),
            new FakeTimeProvider(),
            loggerFactory,
            new NatsStreamingMetrics("nats", NatsStreamOptions.DefaultStreamName, meterFactory: null)));
    }

    /// <summary>
    /// Every service is required.
    /// </summary>
    /// <param name="missing">The service that is <see langword="null"/>.</param>
    [Theory]
    [InlineData("options")]
    [InlineData("streamIdMapper")]
    [InlineData("formatter")]
    [InlineData("timeProvider")]
    [InlineData("loggerFactory")]
    [InlineData("metrics")]
    public void NullServiceThrows(string missing)
    {
        using var loggerFactory = new FakeLoggerFactory();

        var exception = Assert.Throws<ArgumentNullException>(() => new NatsStreamProviderContext(
            "nats",
            missing == "options" ? null! : new NatsStreamOptions(),
            missing == "streamIdMapper" ? null! : new DefaultCloudEventStreamIdMapper(),
            missing == "formatter" ? null! : new NatsCloudEventFormatter(),
            missing == "timeProvider" ? null! : new FakeTimeProvider(),
            missing == "loggerFactory" ? null! : (ILoggerFactory)loggerFactory,
            missing == "metrics" ? null! : new NatsStreamingMetrics("nats", NatsStreamOptions.DefaultStreamName, meterFactory: null)));

        Assert.Equal(missing, exception.ParamName);
    }
}
