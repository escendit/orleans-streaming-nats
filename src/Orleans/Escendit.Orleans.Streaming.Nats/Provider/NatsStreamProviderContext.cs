// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Microsoft.Extensions.Logging;

/// <summary>
/// The provider-wide services that the queue adapter, the receiver factory, and the receivers share.
/// </summary>
/// <remarks>
/// The adapter factory creates one context per provider. Each type creates its own logger from
/// <see cref="LoggerFactory"/>, so its log category is its own type.
/// </remarks>
internal sealed class NatsStreamProviderContext
{
    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamProviderContext"/> class.
    /// </summary>
    /// <param name="name">The provider name.</param>
    /// <param name="options">The provider options, already validated.</param>
    /// <param name="streamIdMapper">The mapper from CloudEvents to streams.</param>
    /// <param name="formatter">The CloudEvent formatter.</param>
    /// <param name="timeProvider">The clock.</param>
    /// <param name="loggerFactory">Creates the loggers.</param>
    /// <param name="metrics">The metrics of the provider.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty.</exception>
    public NatsStreamProviderContext(
        string name,
        NatsStreamOptions options,
        ICloudEventStreamIdMapper streamIdMapper,
        NatsCloudEventFormatter formatter,
        TimeProvider timeProvider,
        ILoggerFactory loggerFactory,
        NatsStreamingMetrics metrics)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(streamIdMapper);
        ArgumentNullException.ThrowIfNull(formatter);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        ArgumentNullException.ThrowIfNull(metrics);

        Name = name;
        Options = options;
        StreamIdMapper = streamIdMapper;
        Formatter = formatter;
        TimeProvider = timeProvider;
        LoggerFactory = loggerFactory;
        Metrics = metrics;
    }

    /// <summary>
    /// Gets the provider name.
    /// </summary>
    /// <value>The provider name.</value>
    public string Name { get; }

    /// <summary>
    /// Gets the provider options.
    /// </summary>
    /// <value>The options, already validated.</value>
    public NatsStreamOptions Options { get; }

    /// <summary>
    /// Gets the mapper from CloudEvents to streams.
    /// </summary>
    /// <value>The mapper.</value>
    public ICloudEventStreamIdMapper StreamIdMapper { get; }

    /// <summary>
    /// Gets the CloudEvent formatter.
    /// </summary>
    /// <value>The formatter.</value>
    public NatsCloudEventFormatter Formatter { get; }

    /// <summary>
    /// Gets the clock.
    /// </summary>
    /// <value>The time provider.</value>
    public TimeProvider TimeProvider { get; }

    /// <summary>
    /// Gets the factory of the loggers.
    /// </summary>
    /// <value>The logger factory.</value>
    public ILoggerFactory LoggerFactory { get; }

    /// <summary>
    /// Gets the metrics of the provider.
    /// </summary>
    /// <value>The metrics.</value>
    public NatsStreamingMetrics Metrics { get; }
}
