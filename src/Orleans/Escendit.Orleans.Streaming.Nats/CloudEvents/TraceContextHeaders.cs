// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using NATS.Client.Core;

/// <summary>
/// Adds the trace context of an activity to an encoded CloudEvent that has none, and reads it from a received
/// message.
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
    /// <c>ce-traceparent</c>. The trace state goes through <see cref="TraceStateSanitizer"/>: a malformed one isn't
    /// added, and one that is too long loses entries.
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
        if (TraceStateSanitizer.Sanitize(activity.TraceStateString) is { } traceState)
        {
            headers[TraceStateHeader] = NatsHeaderValueEncoding.Encode(traceState);
        }
    }

    /// <summary>
    /// Reads <c>ce-traceparent</c> and <c>ce-tracestate</c> from the headers of a received message, without decoding
    /// the CloudEvent.
    /// </summary>
    /// <param name="headers">The headers, or <see langword="null"/>.</param>
    /// <param name="traceParent">The decoded <c>traceparent</c>, or <see langword="null"/>. It isn't validated.</param>
    /// <param name="traceState">The decoded <c>tracestate</c> after <see cref="TraceStateSanitizer"/>, or
    /// <see langword="null"/> if there is none or it is malformed.</param>
    /// <returns><see langword="true"/> if the headers have exactly one well-formed <c>ce-traceparent</c>.</returns>
    public static bool TryRead(
        NatsHeaders? headers,
        [NotNullWhen(true)] out string? traceParent,
        out string? traceState)
    {
        traceParent = null;
        traceState = null;
        if (!TryReadSingle(headers, TraceParentHeader, out var parent))
        {
            return false;
        }

        traceParent = parent;
        if (TryReadSingle(headers, TraceStateHeader, out var state))
        {
            traceState = TraceStateSanitizer.Sanitize(state);
        }

        return true;
    }

    private static bool TryReadSingle(NatsHeaders? headers, string name, [NotNullWhen(true)] out string? value)
    {
        value = null;
        return headers is not null
            && headers.TryGetValue(name, out var values)
            && values.Count == 1
            && values[0] is { } encoded
            && NatsHeaderValueEncoding.TryDecode(encoded, out value);
    }
}
