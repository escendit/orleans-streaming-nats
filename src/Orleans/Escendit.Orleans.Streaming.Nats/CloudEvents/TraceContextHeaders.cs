// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using System.Diagnostics;
using NATS.Client.Core;

/// <summary>
/// Adds the trace context of an activity to an encoded CloudEvent that has none.
/// </summary>
/// <remarks>
/// <para>
/// The headers are the ones <see cref="NatsCloudEventFormatter.Encode"/> writes, so <c>ce-traceparent</c> is there
/// exactly when the CloudEvent has a <c>traceparent</c>. Adding the headers has the same effect on the wire as setting
/// the attributes, and it leaves the caller's CloudEvent unchanged.
/// </para>
/// <para>
/// Only a W3C activity has a <c>traceparent</c>: an activity with a hierarchical ID adds nothing. The values are
/// percent-encoded with <see cref="NatsHeaderValueEncoding"/>, like every other attribute header.
/// </para>
/// </remarks>
internal static class TraceContextHeaders
{
    private const string TraceParentHeader = NatsCloudEventFormatter.AttributeHeaderPrefix + CloudEventAttributes.TraceParent;

    private const string TraceStateHeader = NatsCloudEventFormatter.AttributeHeaderPrefix + CloudEventAttributes.TraceState;

    /// <summary>
    /// Adds <c>ce-traceparent</c> and <c>ce-tracestate</c> from an activity, if the headers have no
    /// <c>ce-traceparent</c>.
    /// </summary>
    /// <param name="headers">The headers of a CloudEvent encoded in binary mode.</param>
    /// <param name="activity">The activity, usually <see cref="Activity.Current"/>, or <see langword="null"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="headers"/> is <see langword="null"/>.</exception>
    public static void AddIfMissing(NatsHeaders headers, Activity? activity)
    {
        ArgumentNullException.ThrowIfNull(headers);

        if (headers.ContainsKey(TraceParentHeader)
            || activity is not { IdFormat: ActivityIdFormat.W3C, Id: { } traceParent })
        {
            return;
        }

        headers[TraceParentHeader] = NatsHeaderValueEncoding.Encode(traceParent);
        if (!string.IsNullOrEmpty(activity.TraceStateString))
        {
            headers[TraceStateHeader] = NatsHeaderValueEncoding.Encode(activity.TraceStateString);
        }
    }
}
