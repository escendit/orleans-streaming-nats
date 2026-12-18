// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests;

using System.Diagnostics.Metrics;

/// <summary>
/// Records the <see cref="long"/> measurements of the meters of one <see cref="IMeterFactory"/>.
/// </summary>
internal sealed class MetricRecorder : IDisposable
{
    private readonly MeterListener _listener = new();
    private readonly List<RecordedMeasurement> _measurements = [];

    /// <summary>
    /// Initializes a new instance of the <see cref="MetricRecorder"/> class, and starts listening.
    /// </summary>
    /// <param name="meterFactory">The factory whose meters are recorded; the meters of any other scope aren't.</param>
    public MetricRecorder(IMeterFactory meterFactory)
    {
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (ReferenceEquals(instrument.Meter.Scope, meterFactory))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            var recorded = new RecordedMeasurement(
                instrument.Meter.Name,
                instrument.Name,
                value,
                tags.ToArray().ToDictionary(tag => tag.Key, tag => tag.Value, StringComparer.Ordinal));
            lock (_measurements)
            {
                _measurements.Add(recorded);
            }
        });
        _listener.Start();
    }

    /// <summary>
    /// Gets the measurements of an instrument, in order.
    /// </summary>
    /// <param name="instrumentName">The instrument name.</param>
    /// <returns>The measurements.</returns>
    public IReadOnlyList<RecordedMeasurement> Get(string instrumentName)
    {
        lock (_measurements)
        {
            return [.. _measurements.Where(measurement => measurement.InstrumentName == instrumentName)];
        }
    }

    /// <inheritdoc />
    public void Dispose() => _listener.Dispose();

    /// <summary>
    /// A recorded measurement.
    /// </summary>
    /// <param name="MeterName">The name of the instrument's meter.</param>
    /// <param name="InstrumentName">The instrument name.</param>
    /// <param name="Value">The value.</param>
    /// <param name="Tags">The tags, by name.</param>
    internal sealed record RecordedMeasurement(
        string MeterName,
        string InstrumentName,
        long Value,
        IReadOnlyDictionary<string, object?> Tags);
}
