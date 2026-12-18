// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsEventType"/>.
/// </summary>
public class NatsEventTypeTests
{
    private const string TypePrefix = "com.escendit.";

    /// <summary>
    /// Gets event types (types without their prefix) that are not <c>{domain}.{entity}.{event}.v{major}</c>.
    /// </summary>
    /// <returns>The event types.</returns>
    public static TheoryData<string> InvalidEventTypes() =>
    [
        string.Empty,
        "sales.order.placed",
        "sales.order.placed.v",
        "sales.order.placed.vx",
        "sales.order.placed.V1",
        "sales.order.placed.v1a",
        "sales.order.placed.1",
        "sales.order.placed.v-1",
        "sales.order.placed.v01",
        "sales.order.placed.v00",
        "sales.order.placed.v١",
        "sales.order.placed.v1.",
        "order.placed.v1",
        "eu.sales.order.placed.v1",
        "sales..placed.v1",
        ".sales.order.placed.v1",
        "sales.ord*r.placed.v1",
        "sales.order.>.v1",
        "sales.order.pla ced.v1",
        "sales.order\t.placed.v1",
    ];

    /// <summary>
    /// Parsing a valid type returns the type without its prefix.
    /// </summary>
    /// <param name="type">The type.</param>
    /// <param name="expected">The expected event type.</param>
    [Theory]
    [InlineData("com.escendit.sales.order.placed.v1", "sales.order.placed.v1")]
    [InlineData("com.escendit.sales.order.paid.v0", "sales.order.paid.v0")]
    [InlineData("com.escendit.billing.invoice.issued.v12", "billing.invoice.issued.v12")]
    public void ParseReturnsTypeWithoutPrefix(string type, string expected)
    {
        var eventType = NatsEventType.Parse(type, TypePrefix, nameof(type));

        Assert.Equal(expected, eventType.ToString());
    }

    /// <summary>
    /// Parsing a type that doesn't start with the prefix throws with the given parameter name.
    /// </summary>
    [Fact]
    public void ParseRejectsTypeWithoutPrefix()
    {
        var exception = Assert.Throws<ArgumentException>(
            () => NatsEventType.Parse("org.example.sales.order.placed.v1", TypePrefix, "cloudEvent"));

        Assert.Equal("cloudEvent", exception.ParamName);
        Assert.Contains("'com.escendit.'", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Parsing a type whose event type is invalid throws with the given parameter name.
    /// </summary>
    /// <param name="eventType">The invalid event type.</param>
    [Theory]
    [MemberData(nameof(InvalidEventTypes))]
    public void ParseRejectsInvalidEventType(string eventType)
    {
        var exception = Assert.Throws<ArgumentException>(
            () => NatsEventType.Parse(TypePrefix + eventType, TypePrefix, "cloudEvent"));

        Assert.Equal("cloudEvent", exception.ParamName);
    }

    /// <summary>
    /// The domain and the entity of a valid event type are its first two tokens.
    /// </summary>
    /// <param name="eventType">The event type.</param>
    /// <param name="expectedDomain">The expected domain.</param>
    /// <param name="expectedEntity">The expected entity.</param>
    [Theory]
    [InlineData("sales.order.placed.v1", "sales", "order")]
    [InlineData("billing.invoice.issued.v12", "billing", "invoice")]
    [InlineData("ä.ü.ö.v0", "ä", "ü")]
    public void DomainAndEntityAreFirstTwoTokens(string eventType, string expectedDomain, string expectedEntity)
    {
        var valid = NatsEventType.TryGetDomainAndEntity(eventType, out var domain, out var entity);

        Assert.True(valid);
        Assert.Equal(expectedDomain, eventType[domain]);
        Assert.Equal(expectedEntity, eventType[entity]);
    }

    /// <summary>
    /// An invalid event type has no domain and entity.
    /// </summary>
    /// <param name="eventType">The invalid event type.</param>
    [Theory]
    [MemberData(nameof(InvalidEventTypes))]
    public void InvalidEventTypeHasNoDomainAndEntity(string eventType)
    {
        Assert.False(NatsEventType.TryGetDomainAndEntity(eventType, out _, out _));
    }
}
