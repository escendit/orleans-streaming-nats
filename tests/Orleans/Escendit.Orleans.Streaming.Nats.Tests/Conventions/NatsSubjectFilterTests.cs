// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsSubjectFilter"/>.
/// </summary>
public class NatsSubjectFilterTests
{
    /// <summary>
    /// Gets filters paired with subjects they match for every subject under them.
    /// </summary>
    /// <value>The filter and the subject.</value>
    public static TheoryData<string, string> CoveringFilters { get; } = new()
    {
        { "events.>", "events.>" },
        { "*.>", "events.>" },
        { ">", "events.>" },
        { ">", "dlq.events.>" },
        { "dlq.>", "dlq.events.>" },
        { "dlq.*.>", "dlq.events.>" },
        { "events.*.>", "events.*.>" },
        { "events.*.>", "events.a.>" },
        { "events.*", "events.*" },
        { "events.*", "events.a" },
        { "events.a", "events.a" },
        { "events.>", "events.a.b" },
    };

    /// <summary>
    /// Gets filters paired with subjects they match only partly, or not at all.
    /// </summary>
    /// <value>The filter and the subject.</value>
    public static TheoryData<string, string> NonCoveringFilters { get; } = new()
    {
        { "events.*", "events.>" },
        { "events.*.>", "events.>" },
        { "events.0.>", "events.>" },
        { "events.*.*", "events.>" },
        { "eventsx.>", "events.>" },
        { "other.>", "events.>" },
        { "events", "events.>" },
        { "events.>", "events" },
        { "dlq.events.>", "events.>" },
        { "events.a", "events.*" },
        { "events.a.>", "events.*.>" },
        { "events.a", "events.a.b" },
    };

    /// <summary>
    /// A filter covers a subject when it matches every subject the subject matches: <c>*</c> matches any one token,
    /// and a trailing <c>&gt;</c> matches one or more tokens.
    /// </summary>
    /// <param name="filter">The filter.</param>
    /// <param name="subject">The subject.</param>
    [Theory]
    [MemberData(nameof(CoveringFilters))]
    public void FilterCoversSubjectsItMatchesForEverySubjectUnderThem(string filter, string subject)
    {
        Assert.True(NatsSubjectFilter.Covers(filter, subject));
    }

    /// <summary>
    /// A filter doesn't cover a subject when some subject the subject matches isn't matched by the filter.
    /// </summary>
    /// <param name="filter">The filter.</param>
    /// <param name="subject">The subject.</param>
    [Theory]
    [MemberData(nameof(NonCoveringFilters))]
    public void FilterDoesNotCoverSubjectsItMatchesOnlyPartly(string filter, string subject)
    {
        Assert.False(NatsSubjectFilter.Covers(filter, subject));
    }

    /// <summary>
    /// A <see langword="null"/> filter or subject throws <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void NullArgumentsThrow()
    {
        Assert.Equal("filter", Assert.Throws<ArgumentNullException>(() => NatsSubjectFilter.Covers(null!, "a")).ParamName);
        Assert.Equal("subject", Assert.Throws<ArgumentNullException>(() => NatsSubjectFilter.Covers("a", null!)).ParamName);
    }
}
