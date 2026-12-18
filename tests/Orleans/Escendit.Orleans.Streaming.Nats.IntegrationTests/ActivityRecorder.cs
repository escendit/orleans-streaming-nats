// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using System.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Diagnostics;

/// <summary>
/// Samples and records the provider's activities of one test only, so tests that run in parallel neither see nor
/// sample each other's activities. Adapted from the unit tests' recorder, which this project can't reference.
/// </summary>
/// <remarks>
/// An <see cref="ActivityListener"/> is process-wide: it is called for every activity of the source, and its
/// <see cref="ActivityListener.ActivityStopped"/> even for activities another listener sampled. The recorder samples
/// an activity only if it has the test's tag, and records it only if it does.
/// </remarks>
internal sealed class ActivityRecorder : IDisposable
{
    private readonly ActivityListener _listener;
    private readonly List<Activity> _stopped = [];

    private ActivityRecorder(string key, string value)
    {
        _listener = new()
        {
            ShouldListenTo = source => source.Name == NatsStreamingTelemetry.Name,
            Sample = (ref options) => options.Tags?.Any(tag => tag.Key == key && Equals(tag.Value, value)) == true
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None,
            ActivityStopped = activity =>
            {
                if (Equals(activity.GetTagItem(key), value))
                {
                    lock (_stopped)
                    {
                        _stopped.Add(activity);
                    }
                }
            },
        };
        ActivitySource.AddActivityListener(_listener);
    }

    /// <summary>
    /// Gets the recorded activities, in the order they stopped.
    /// </summary>
    /// <value>The activities.</value>
    public IReadOnlyList<Activity> Stopped
    {
        get
        {
            lock (_stopped)
            {
                return [.. _stopped];
            }
        }
    }

    /// <summary>
    /// Creates a recorder for the activities with a tag, such as the activities on a test-specific subject.
    /// </summary>
    /// <param name="key">The tag name.</param>
    /// <param name="value">The tag value.</param>
    /// <returns>The recorder.</returns>
    public static ActivityRecorder ForTag(string key, string value) => new(key, value);

    /// <inheritdoc />
    public void Dispose() => _listener.Dispose();
}
