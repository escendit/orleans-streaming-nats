// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsConsumerFilter"/>.
/// </summary>
public class NatsConsumerFilterTests
{
    /// <summary>
    /// Without an additional filter, the consumer of a partition takes every subject of the partition.
    /// </summary>
    [Fact]
    public void FilterIsPrefixPartitionAndWildcardWithoutAdditionalFilter()
    {
        Assert.Equal("events.3.>", NatsConsumerFilter.Create("events", 3, additionalFilter: null));
    }

    /// <summary>
    /// An additional filter takes the place of the trailing wildcard, under the partition.
    /// </summary>
    /// <param name="additionalFilter">The additional filter.</param>
    /// <param name="expected">The expected filter subject.</param>
    [Theory]
    [InlineData("org-01.>", "events.3.org-01.>")]
    [InlineData("*.sales.>", "events.3.*.sales.>")]
    [InlineData("org-01.sales.order.placed.v1.*", "events.3.org-01.sales.order.placed.v1.*")]
    public void AdditionalFilterReplacesTrailingWildcard(string additionalFilter, string expected)
    {
        Assert.Equal(expected, NatsConsumerFilter.Create("events", 3, additionalFilter));
    }

    /// <summary>
    /// A subject prefix of several tokens is kept as it is.
    /// </summary>
    [Fact]
    public void MultiTokenSubjectPrefixIsKept()
    {
        Assert.Equal("a.b.7.>", NatsConsumerFilter.Create("a.b", 7, additionalFilter: null));
    }

    /// <summary>
    /// An empty additional filter means none, like <see langword="null"/>.
    /// </summary>
    [Fact]
    public void EmptyAdditionalFilterMeansNone()
    {
        Assert.Equal("events.3.>", NatsConsumerFilter.Create("events", 3, string.Empty));
    }

    /// <summary>
    /// A <see langword="null"/> subject prefix throws <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void NullSubjectPrefixThrows()
    {
        var exception = Assert.Throws<ArgumentNullException>(() => NatsConsumerFilter.Create(null!, 3, null));
        Assert.Equal("subjectPrefix", exception.ParamName);
    }

    /// <summary>
    /// A negative partition throws <see cref="ArgumentOutOfRangeException"/>.
    /// </summary>
    [Fact]
    public void NegativePartitionThrows()
    {
        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => NatsConsumerFilter.Create("events", -1, null));
        Assert.Equal("partition", exception.ParamName);
    }
}
