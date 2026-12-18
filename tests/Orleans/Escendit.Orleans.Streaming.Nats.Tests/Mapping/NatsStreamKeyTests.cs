// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Mapping;

using Escendit.Orleans.Streaming.Nats.Mapping;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamKey"/>.
/// </summary>
public class NatsStreamKeyTests
{
    /// <summary>
    /// The key is the organization and the aggregate ID, separated by <c>/</c>.
    /// </summary>
    [Fact]
    public void FormatJoinsOrganizationAndAggregateId()
    {
        var key = NatsStreamKey.Format("org-01", "order-12345");

        Assert.Equal("org-01/order-12345", key);
    }

    /// <summary>
    /// Parsing splits the key at the first <c>/</c>, so the aggregate ID may contain <c>/</c>.
    /// </summary>
    /// <param name="key">The key.</param>
    /// <param name="expectedOrganization">The expected organization.</param>
    /// <param name="expectedAggregateId">The expected aggregate ID.</param>
    [Theory]
    [InlineData("org-01/order-12345", "org-01", "order-12345")]
    [InlineData("org-01/a/b", "org-01", "a/b")]
    [InlineData("o//", "o", "/")]
    public void TryParseSplitsAtFirstSeparator(string key, string expectedOrganization, string expectedAggregateId)
    {
        var parsed = NatsStreamKey.TryParse(key, out var organization, out var aggregateId);

        Assert.True(parsed);
        Assert.Equal(expectedOrganization, key[organization]);
        Assert.Equal(expectedAggregateId, key[aggregateId]);
    }

    /// <summary>
    /// A key without <c>/</c>, or with an empty organization or aggregate ID, can't be parsed.
    /// </summary>
    /// <param name="key">The key.</param>
    [Theory]
    [InlineData("")]
    [InlineData("org-01")]
    [InlineData("/")]
    [InlineData("/order-12345")]
    [InlineData("org-01/")]
    public void TryParseRejectsIncompleteKey(string key)
    {
        Assert.False(NatsStreamKey.TryParse(key, out _, out _));
    }
}
