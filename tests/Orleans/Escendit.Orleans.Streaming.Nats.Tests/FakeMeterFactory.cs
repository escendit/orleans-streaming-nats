// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests;

using System.Diagnostics.Metrics;
using Escendit.Orleans.Streaming.Nats.Diagnostics;

/// <summary>
/// An in-memory <see cref="IMeterFactory"/>: every meter it creates has the factory as its scope, so a
/// <see cref="MetricRecorder"/> can listen to this factory's meters only, while other tests run in parallel.
/// </summary>
internal sealed class FakeMeterFactory : IMeterFactory
{
    private readonly List<Meter> _meters = [];

    /// <summary>
    /// Creates the metrics of a provider, with a meter of this factory.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The JetStream stream name.</param>
    /// <returns>The metrics.</returns>
    public NatsStreamingMetrics CreateMetrics(string providerName, string streamName) =>
        new(providerName, streamName, this);

    /// <inheritdoc />
    public Meter Create(MeterOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var meter = new Meter(new MeterOptions(options.Name)
        {
            Version = options.Version,
            Tags = options.Tags,
            Scope = this,
        });
        _meters.Add(meter);
        return meter;
    }

    /// <summary>
    /// Disposes the meters the factory created.
    /// </summary>
    public void Dispose()
    {
        foreach (var meter in _meters)
        {
            meter.Dispose();
        }
    }
}
