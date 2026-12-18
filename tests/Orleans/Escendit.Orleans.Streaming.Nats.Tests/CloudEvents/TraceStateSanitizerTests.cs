// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.CloudEvents;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Xunit;

/// <summary>
/// Tests for <see cref="TraceStateSanitizer"/>: the W3C Trace Context limits on <c>tracestate</c>.
/// </summary>
public class TraceStateSanitizerTests
{
    /// <summary>
    /// Gets well-formed trace states, which are kept as they are.
    /// </summary>
    /// <value>The trace states.</value>
    public static TheoryData<string> WellFormedTraceStates =>
    [
        "congo=t61rcWkgMzE",
        "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7",
        "fw529a3039@dt=FQ8Z",
        "ot=th:c;rv:6e6d1a75832a2f",
        "0a*b/c_d-e=x y",
        "dd=s:1;o:rum;p:00f067aa0ba902b7",
        $"{new string('k', 256)}={new string('v', 128)}",
        $"k={new string('v', 256)}",
    ];

    /// <summary>
    /// Gets malformed trace states, which are dropped as a whole.
    /// </summary>
    /// <value>The trace states.</value>
    public static TheoryData<string> MalformedTraceStates =>
    [
        "Congo=t61rcWkgMzE",
        "congo",
        "=t61rcWkgMzE",
        "congo=",
        "_congo=t61rcWkgMzE",
        "co ngo=t61rcWkgMzE",
        "congo=t61=rcWkgMzE",
        "congo=t61rcWkgMzEé",
        "congo=t61rc\u0001WkgMzE",
        "rojo=00f067aa0ba902b7,Congo=t61rcWkgMzE",
        $"{new string('k', 257)}=v",
        $"k={new string('v', 257)}",
    ];

    /// <summary>
    /// A well-formed trace state is kept as it is.
    /// </summary>
    /// <param name="traceState">The trace state.</param>
    [Theory]
    [MemberData(nameof(WellFormedTraceStates))]
    public void WellFormedTraceStateIsKept(string traceState)
    {
        var sanitized = TraceStateSanitizer.Sanitize(traceState);

        Assert.Equal(traceState, sanitized);
    }

    /// <summary>
    /// A trace state with a malformed entry is dropped as a whole, like the OpenTelemetry propagator does.
    /// </summary>
    /// <param name="traceState">The trace state.</param>
    [Theory]
    [MemberData(nameof(MalformedTraceStates))]
    public void MalformedTraceStateIsDropped(string traceState)
    {
        var sanitized = TraceStateSanitizer.Sanitize(traceState);

        Assert.Null(sanitized);
    }

    /// <summary>
    /// A missing trace state, or one without entries, is <see langword="null"/>.
    /// </summary>
    /// <param name="traceState">The trace state.</param>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ,\t, ")]
    public void TraceStateWithoutEntriesIsNull(string? traceState)
    {
        var sanitized = TraceStateSanitizer.Sanitize(traceState);

        Assert.Null(sanitized);
    }

    /// <summary>
    /// The optional whitespace around entries is removed, and empty entries are skipped.
    /// </summary>
    [Fact]
    public void WhitespaceAndEmptyEntriesAreRemoved()
    {
        var sanitized = TraceStateSanitizer.Sanitize(" congo=t61rcWkgMzE ,\t,rojo=00f067aa0ba902b7\t");

        Assert.Equal("congo=t61rcWkgMzE,rojo=00f067aa0ba902b7", sanitized);
    }

    /// <summary>
    /// A trace state with the maximum of 32 entries is kept.
    /// </summary>
    [Fact]
    public void TraceStateWith32EntriesIsKept()
    {
        var traceState = Entries(32);

        var sanitized = TraceStateSanitizer.Sanitize(traceState);

        Assert.Equal(traceState, sanitized);
    }

    /// <summary>
    /// A trace state with more than 32 entries is dropped as a whole.
    /// </summary>
    [Fact]
    public void TraceStateWithMoreThan32EntriesIsDropped()
    {
        var sanitized = TraceStateSanitizer.Sanitize(Entries(33));

        Assert.Null(sanitized);
    }

    /// <summary>
    /// Of the entries with the same key, only the first is kept.
    /// </summary>
    [Fact]
    public void FirstEntryOfDuplicateKeyIsKept()
    {
        var sanitized = TraceStateSanitizer.Sanitize("congo=first,rojo=00f067aa0ba902b7,congo=second");

        Assert.Equal("congo=first,rojo=00f067aa0ba902b7", sanitized);
    }

    /// <summary>
    /// A trace state of exactly 512 characters is kept.
    /// </summary>
    [Fact]
    public void TraceStateOf512CharactersIsKept()
    {
        var traceState = $"a={new string('x', 254)},b={new string('y', 253)}";

        var sanitized = TraceStateSanitizer.Sanitize(traceState);

        Assert.Equal(512, traceState.Length);
        Assert.Equal(traceState, sanitized);
    }

    /// <summary>
    /// A trace state longer than 512 characters loses its entries longer than 128 characters first, starting from the
    /// end, and keeps the order of the others.
    /// </summary>
    [Fact]
    public void OversizedTraceStateDropsLargeEntriesFirst()
    {
        var large1 = $"large1={new string('x', 200)}";
        var large2 = $"large2={new string('y', 200)}";
        var small = $"small={new string('z', 100)}";
        var traceState = $"{large1},{small},{large2},last=1";

        var sanitized = TraceStateSanitizer.Sanitize(traceState);

        Assert.Equal($"{large1},{small},last=1", sanitized);
    }

    /// <summary>
    /// A trace state longer than 512 characters without large entries loses whole entries from the end until it fits.
    /// </summary>
    [Fact]
    public void OversizedTraceStateDropsEntriesFromTheEnd()
    {
        var entries = Enumerable.Range(0, 10).Select(index => $"k{index}={new string('v', 60)}").ToArray();
        var traceState = string.Join(',', entries);

        var sanitized = TraceStateSanitizer.Sanitize(traceState);

        Assert.Equal(string.Join(',', entries.Take(8)), sanitized);
        Assert.True(sanitized!.Length <= 512);
    }

    /// <summary>
    /// A single entry longer than 512 characters, which keys and values of the maximum length make, is removed, and
    /// nothing is left.
    /// </summary>
    [Fact]
    public void SingleEntryLongerThan512CharactersIsDropped()
    {
        var sanitized = TraceStateSanitizer.Sanitize($"{new string('k', 256)}={new string('v', 256)}");

        Assert.Null(sanitized);
    }

    private static string Entries(int count) =>
        string.Join(',', Enumerable.Range(0, count).Select(index => $"k{index}=v{index}"));
}
