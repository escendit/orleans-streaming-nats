// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.CloudEvents;

using System.Diagnostics;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for <see cref="TraceContextHeaders"/>.
/// </summary>
public class TraceContextHeadersTests
{
    private const string TraceParentHeader = "ce-traceparent";

    private const string TraceStateHeader = "ce-tracestate";

    private const string ParentTraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private const string ExistingTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    /// <summary>
    /// Without a <c>ce-traceparent</c> header, the W3C ID of the activity is added.
    /// </summary>
    [Fact]
    public void TraceParentIsAddedFromActivity()
    {
        var headers = new NatsHeaders();
        using var activity = StartActivity();

        TraceContextHeaders.AddIfMissing(headers, activity);

        Assert.Equal(activity.Id, Assert.Single(headers[TraceParentHeader]));
        Assert.StartsWith("00-0af7651916cd43dd8448eb211c80319c-", activity.Id, StringComparison.Ordinal);
    }

    /// <summary>
    /// The trace state of the activity is added as <c>ce-tracestate</c>, percent-encoded.
    /// </summary>
    [Fact]
    public void TraceStateIsAddedWhenActivityHasOne()
    {
        var headers = new NatsHeaders();
        using var activity = StartActivity();
        activity.TraceStateString = "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7";

        TraceContextHeaders.AddIfMissing(headers, activity);

        Assert.Equal("congo=t61rcWkgMzE,rojo=00f067aa0ba902b7", Assert.Single(headers[TraceStateHeader]));
    }

    /// <summary>
    /// An activity without trace state adds no <c>ce-tracestate</c>.
    /// </summary>
    [Fact]
    public void TraceStateIsNotAddedWithoutOne()
    {
        var headers = new NatsHeaders();
        using var activity = StartActivity();

        TraceContextHeaders.AddIfMissing(headers, activity);

        Assert.False(headers.ContainsKey(TraceStateHeader));
    }

    /// <summary>
    /// An existing <c>ce-traceparent</c> is never overwritten, and no trace state is added next to it.
    /// </summary>
    [Fact]
    public void ExistingTraceParentIsKept()
    {
        var headers = new NatsHeaders { [TraceParentHeader] = ExistingTraceParent };
        using var activity = StartActivity();
        activity.TraceStateString = "congo=t61rcWkgMzE";

        TraceContextHeaders.AddIfMissing(headers, activity);

        Assert.Equal(ExistingTraceParent, Assert.Single(headers[TraceParentHeader]));
        Assert.False(headers.ContainsKey(TraceStateHeader));
    }

    /// <summary>
    /// Without an activity, nothing is added.
    /// </summary>
    [Fact]
    public void NothingIsAddedWithoutActivity()
    {
        var headers = new NatsHeaders();

        TraceContextHeaders.AddIfMissing(headers, activity: null);

        Assert.Empty(headers);
    }

    /// <summary>
    /// An activity with a hierarchical ID has no W3C <c>traceparent</c>, so nothing is added.
    /// </summary>
    [Fact]
    public void NothingIsAddedForHierarchicalActivity()
    {
        var headers = new NatsHeaders();
        using var activity = new Activity("test");
        activity.SetIdFormat(ActivityIdFormat.Hierarchical);
        activity.Start();

        TraceContextHeaders.AddIfMissing(headers, activity);

        Assert.Empty(headers);
    }

    /// <summary>
    /// The trace context of a received message is read from its headers, decoded.
    /// </summary>
    [Fact]
    public void TryReadReturnsDecodedTraceParentAndState()
    {
        var headers = new NatsHeaders
        {
            [TraceParentHeader] = ExistingTraceParent,
            [TraceStateHeader] = NatsHeaderValueEncoding.Encode("congo=t61rcWkgMzE,rojo=00f067aa0ba902b7"),
        };

        var found = TraceContextHeaders.TryRead(headers, out var traceParent, out var traceState);

        Assert.True(found);
        Assert.Equal(ExistingTraceParent, traceParent);
        Assert.Equal("congo=t61rcWkgMzE,rojo=00f067aa0ba902b7", traceState);
    }

    /// <summary>
    /// A <c>ce-traceparent</c> without <c>ce-tracestate</c> is read with no trace state.
    /// </summary>
    [Fact]
    public void TryReadWithoutTraceStateReturnsNullState()
    {
        var headers = new NatsHeaders { [TraceParentHeader] = ExistingTraceParent };

        var found = TraceContextHeaders.TryRead(headers, out var traceParent, out var traceState);

        Assert.True(found);
        Assert.Equal(ExistingTraceParent, traceParent);
        Assert.Null(traceState);
    }

    /// <summary>
    /// Headers without <c>ce-traceparent</c>, or no headers at all, have no trace context.
    /// </summary>
    [Fact]
    public void TryReadWithoutTraceParentReturnsFalse()
    {
        var headers = new NatsHeaders { [TraceStateHeader] = "congo=t61rcWkgMzE" };

        Assert.False(TraceContextHeaders.TryRead(headers, out var traceParent, out var traceState));
        Assert.Null(traceParent);
        Assert.Null(traceState);
        Assert.False(TraceContextHeaders.TryRead(headers: null, out _, out _));
    }

    /// <summary>
    /// A <c>ce-traceparent</c> that is repeated, or isn't a well-formed header value, isn't read.
    /// </summary>
    [Fact]
    public void TryReadIgnoresRepeatedOrMalformedTraceParent()
    {
        var repeated = new NatsHeaders { [TraceParentHeader] = new([ExistingTraceParent, ParentTraceParent]) };
        var malformed = new NatsHeaders { [TraceParentHeader] = "00-%zz" };

        Assert.False(TraceContextHeaders.TryRead(repeated, out _, out _));
        Assert.False(TraceContextHeaders.TryRead(malformed, out _, out _));
    }

    /// <summary>
    /// A malformed <c>ce-tracestate</c> is dropped, and the <c>traceparent</c> is still read.
    /// </summary>
    [Fact]
    public void TryReadDropsMalformedTraceStateButKeepsTraceParent()
    {
        var headers = new NatsHeaders
        {
            [TraceParentHeader] = ExistingTraceParent,
            [TraceStateHeader] = NatsHeaderValueEncoding.Encode("Not A=valid tracestate"),
        };

        var found = TraceContextHeaders.TryRead(headers, out var traceParent, out var traceState);

        Assert.True(found);
        Assert.Equal(ExistingTraceParent, traceParent);
        Assert.Null(traceState);
    }

    /// <summary>
    /// A <c>ce-tracestate</c> longer than 512 characters is read without its last entries.
    /// </summary>
    [Fact]
    public void TryReadTruncatesOversizedTraceState()
    {
        var entries = Enumerable.Range(0, 10).Select(index => $"k{index}={new string('v', 60)}").ToArray();
        var headers = new NatsHeaders
        {
            [TraceParentHeader] = ExistingTraceParent,
            [TraceStateHeader] = NatsHeaderValueEncoding.Encode(string.Join(',', entries)),
        };

        TraceContextHeaders.TryRead(headers, out _, out var traceState);

        Assert.Equal(string.Join(',', entries.Take(8)), traceState);
    }

    /// <summary>
    /// The malformed trace state of an activity isn't added, but its <c>traceparent</c> is.
    /// </summary>
    [Fact]
    public void MalformedTraceStateOfActivityIsNotAdded()
    {
        var headers = new NatsHeaders();
        using var activity = StartActivity();
        activity.TraceStateString = "Not A=valid tracestate";

        TraceContextHeaders.AddIfMissing(headers, activity);

        Assert.Equal(activity.Id, Assert.Single(headers[TraceParentHeader]));
        Assert.False(headers.ContainsKey(TraceStateHeader));
    }

    private static Activity StartActivity()
    {
        var activity = new Activity("test");
        activity.SetParentId(ParentTraceParent);
        activity.Start();
        return activity;
    }
}
