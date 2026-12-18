// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests;

using System.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Diagnostics;

/// <summary>
/// Samples and records the provider's activities of one test only, so tests that run in parallel neither see nor
/// sample each other's activities.
/// </summary>
/// <remarks>
/// An <see cref="ActivityListener"/> is process-wide: it is called for every activity of the source, and its
/// <see cref="ActivityListener.ActivityStopped"/> even for activities another listener sampled. The recorder samples
/// an activity only if it belongs to the test, and records it only if it does.
/// </remarks>
internal sealed class ActivityRecorder : IDisposable
{
    private readonly ActivityListener _listener;
    private readonly List<Activity> _stopped = [];

    private ActivityRecorder(
        Func<ActivityCreationOptions<ActivityContext>, bool> sample,
        Func<Activity, bool> record)
    {
        _listener = new()
        {
            ShouldListenTo = source => source.Name == NatsStreamingTelemetry.Name,
            Sample = (ref options) => sample(options)
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None,
            ActivityStopped = activity =>
            {
                if (record(activity))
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
    /// Creates a recorder for the activities of one trace.
    /// </summary>
    /// <param name="traceId">The trace the test's activities belong to.</param>
    /// <returns>The recorder.</returns>
    public static ActivityRecorder ForTrace(ActivityTraceId traceId) =>
        new(options => options.Parent.TraceId == traceId, activity => activity.TraceId == traceId);

    /// <summary>
    /// Creates a recorder for the activities with a tag, such as root activities of a test-specific consumer.
    /// </summary>
    /// <param name="key">The tag name.</param>
    /// <param name="value">The tag value.</param>
    /// <returns>The recorder.</returns>
    public static ActivityRecorder ForTag(string key, string value) =>
        new(
            options => options.Tags?.Any(tag => tag.Key == key && Equals(tag.Value, value)) == true,
            activity => Equals(activity.GetTagItem(key), value));

    /// <summary>
    /// Starts a parent activity in a new trace, as a grain call would be.
    /// </summary>
    /// <returns>The started activity; the caller disposes it.</returns>
    public static Activity StartParent()
    {
        var activity = new Activity("test-parent");
        activity.SetParentId(ActivityTraceId.CreateRandom(), ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded);
        activity.Start();
        return activity;
    }

    /// <inheritdoc />
    public void Dispose() => _listener.Dispose();
}
