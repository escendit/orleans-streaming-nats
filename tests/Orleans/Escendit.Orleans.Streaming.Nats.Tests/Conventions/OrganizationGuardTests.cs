// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using Escendit.Orleans.Streaming.Nats.Conventions;
using global::Orleans.Runtime;
using Xunit;

/// <summary>
/// Tests for <see cref="OrganizationGuard"/>.
/// </summary>
public class OrganizationGuardTests
{
    private const string StreamNamespace = "sales.order.placed.v1";

    /// <summary>
    /// An event whose organization is the organization in the stream key passes.
    /// </summary>
    /// <param name="key">The stream key.</param>
    /// <param name="organization">The event's organization.</param>
    [Theory]
    [InlineData("org-01/order-12345", "org-01")]
    [InlineData("org-01/a/b", "org-01")]
    [InlineData("örg/kunde-ä", "örg")]
    public void MatchingOrganizationDoesNotThrow(string key, string organization)
    {
        var streamId = StreamId.Create(StreamNamespace, key);

        var exception = Record.Exception(() => OrganizationGuard.ThrowIfMismatch(streamId, organization));

        Assert.Null(exception);
    }

    /// <summary>
    /// An event whose organization differs from the organization in the stream key is rejected.
    /// </summary>
    /// <param name="key">The stream key.</param>
    /// <param name="organization">The event's organization.</param>
    [Theory]
    [InlineData("org-01/order-12345", "org-02")]
    [InlineData("org-01/order-12345", "org-0")]
    [InlineData("org-01/order-12345", "org-01/order-12345")]
    [InlineData("org-01/org-02", "org-02")]
    public void DifferentOrganizationThrows(string key, string organization)
    {
        var streamId = StreamId.Create(StreamNamespace, key);

        Assert.Throws<OrganizationMismatchException>(() => OrganizationGuard.ThrowIfMismatch(streamId, organization));
    }

    /// <summary>
    /// The organizations are compared ordinally: a different case is a different organization.
    /// </summary>
    [Fact]
    public void OrganizationComparisonIsOrdinal()
    {
        var streamId = StreamId.Create(StreamNamespace, "org-01/order-12345");

        Assert.Throws<OrganizationMismatchException>(() => OrganizationGuard.ThrowIfMismatch(streamId, "ORG-01"));
    }

    /// <summary>
    /// A stream key that isn't <c>{organization}/{aggregate-id}</c> has no organization to match.
    /// </summary>
    /// <param name="key">The stream key.</param>
    [Theory]
    [InlineData("org-01")]
    [InlineData("/order-12345")]
    [InlineData("org-01/")]
    public void UnparsableStreamKeyThrows(string key)
    {
        var streamId = StreamId.Create(StreamNamespace, key);

        Assert.Throws<OrganizationMismatchException>(() => OrganizationGuard.ThrowIfMismatch(streamId, "org-01"));
    }

    /// <summary>
    /// The message names the stream namespace, but neither organization: those identify a tenant.
    /// </summary>
    [Fact]
    public void MessageNamesNamespaceButNotOrganizations()
    {
        var streamId = StreamId.Create(StreamNamespace, "org-01/order-12345");

        var exception = Assert.Throws<OrganizationMismatchException>(
            () => OrganizationGuard.ThrowIfMismatch(streamId, "org-02"));

        Assert.Contains(StreamNamespace, exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("org-01", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("org-02", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("order-12345", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A <see langword="null"/> organization is a programming error, not a mismatch.
    /// </summary>
    [Fact]
    public void NullOrganizationThrowsArgumentNullException()
    {
        var streamId = StreamId.Create(StreamNamespace, "org-01/order-12345");

        Assert.Throws<ArgumentNullException>(() => OrganizationGuard.ThrowIfMismatch(streamId, null!));
    }
}
