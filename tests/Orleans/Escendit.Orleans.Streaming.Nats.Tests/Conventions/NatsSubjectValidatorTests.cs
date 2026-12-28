// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsSubjectValidator"/>.
/// </summary>
public class NatsSubjectValidatorTests
{
    private const string Type = "type";
    private const string Subject = "subject";
    private const string Organization = "organization";
    private const string PartitionKey = "partitionkey";
    private const string PlacedType = "com.escendit.sales.order.placed.v1";

    /// <summary>
    /// Gets CloudEvent types that don't follow the type rules: without the type prefix, or not
    /// <c>{domain}.{entity}.{event}.v{major}</c>.
    /// </summary>
    /// <returns>The types.</returns>
    public static TheoryData<string> InvalidTypes() =>
    [
        "org.example.sales.order.placed.v1",
        "com.escendit.sales.order.placed",
        "com.escendit.eu.sales.order.placed.v1",
        "com.escendit.sales.order.placed.v",
        "com.escendit.sales.order.placed.vX",
        "com.escendit.sales.order.placed.v01",
        "com.escendit.sales..placed.v1",
        "com.escendit.sales.ord*r.placed.v1",
        "com.escendit.sales.order.>.v1",
        "com.escendit.sales.order.pla ced.v1",
        "com.escendit.sales.order​.placed.v1",
    ];

    /// <summary>
    /// Gets non-blank values that aren't a single subject token.
    /// </summary>
    /// <returns>The values.</returns>
    public static TheoryData<string> InvalidTokens() =>
    [
        "acme.corp",
        "org*",
        "org>",
        "org 01",
        "org​01",
        "org﻿",
    ];

    /// <summary>
    /// Gets the attributes the validator checks.
    /// </summary>
    /// <returns>The attribute names.</returns>
    public static TheoryData<string> CheckedAttributes() =>
    [
        Type,
        Organization,
        Subject,
    ];

    /// <summary>
    /// Gets events with a valid envelope, both with valid and with invalid subject values.
    /// </summary>
    /// <returns>The <c>type</c>, <c>organization</c>, and <c>subject</c> of each event.</returns>
    public static TheoryData<string, string, string> EventsWithValidEnvelope()
    {
        var data = new TheoryData<string, string, string>
        {
            { PlacedType, "org-01", "order-12345" },
            { "com.escendit.billing.invoice.issued.v12", "acme", "invoice/2026/42" },
            { "com.escendit.sales.order.paid.v0", "org-01", "order-12345" },
        };

        foreach (var row in InvalidTypes())
        {
            data.Add(row.Data, "org-01", "order-12345");
        }

        foreach (var row in InvalidTokens())
        {
            data.Add(PlacedType, row.Data, "order-12345");
            data.Add(PlacedType, "org-01", row.Data);
        }

        return data;
    }

    /// <summary>
    /// The validator is public, so a publisher can check an event before it publishes it.
    /// </summary>
    [Fact]
    public void TypeIsPublic()
    {
        Assert.True(typeof(NatsSubjectValidator).IsPublic);
    }

    /// <summary>
    /// An event whose attributes make a valid subject is valid.
    /// </summary>
    [Fact]
    public void CompleteEventIsValid()
    {
        var validator = new NatsSubjectValidator();

        var result = validator.Validate(CreateEvent());

        Assert.True(result.IsValid);
        Assert.Empty(result.Violations);
    }

    /// <summary>
    /// The default type prefix is the provider's default, <c>com.escendit.</c>.
    /// </summary>
    [Fact]
    public void DefaultTypePrefixIsEscendit()
    {
        var validator = new NatsSubjectValidator();

        Assert.Equal("com.escendit.", validator.TypePrefix);
    }

    /// <summary>
    /// A missing attribute that goes into the subject is reported as missing.
    /// </summary>
    /// <param name="attributeName">The attribute to remove.</param>
    [Theory]
    [MemberData(nameof(CheckedAttributes))]
    public void MissingAttributeIsReported(string attributeName)
    {
        var validator = new NatsSubjectValidator();
        var cloudEvent = CreateEvent();
        cloudEvent[attributeName] = null;

        var result = validator.Validate(cloudEvent);

        Assert.Equal([new CloudEventViolation(attributeName, CloudEventViolationKind.Missing)], result.Violations);
    }

    /// <summary>
    /// A whitespace-only attribute is reported as empty.
    /// </summary>
    /// <param name="attributeName">The attribute to blank.</param>
    [Theory]
    [MemberData(nameof(CheckedAttributes))]
    public void BlankAttributeIsReported(string attributeName)
    {
        var validator = new NatsSubjectValidator();
        var cloudEvent = CreateEvent();
        cloudEvent[attributeName] = " ";

        var result = validator.Validate(cloudEvent);

        Assert.Equal([new CloudEventViolation(attributeName, CloudEventViolationKind.Empty)], result.Violations);
    }

    /// <summary>
    /// An <c>organization</c> that isn't a string is reported as the wrong type.
    /// </summary>
    [Fact]
    public void OrganizationWithWrongTypeIsReported()
    {
        var validator = new NatsSubjectValidator();
        var extension = CloudEventAttribute.CreateExtension(Organization, CloudEventAttributeType.Integer);
        var cloudEvent = CreateEvent([extension]);
        cloudEvent[extension] = 1;

        var result = validator.Validate(cloudEvent);

        Assert.Equal([new CloudEventViolation(Organization, CloudEventViolationKind.WrongType)], result.Violations);
    }

    /// <summary>
    /// A <c>type</c> without the type prefix, or that isn't <c>{domain}.{entity}.{event}.v{major}</c>, is reported as
    /// the wrong format.
    /// </summary>
    /// <param name="type">The type.</param>
    [Theory]
    [MemberData(nameof(InvalidTypes))]
    public void InvalidTypeIsReportedAsInvalidFormat(string type)
    {
        var validator = new NatsSubjectValidator();
        var cloudEvent = CreateEvent();
        cloudEvent.Type = type;

        var result = validator.Validate(cloudEvent);

        Assert.Equal([new CloudEventViolation(Type, CloudEventViolationKind.InvalidFormat)], result.Violations);
    }

    /// <summary>
    /// An <c>organization</c> or a <c>subject</c> that isn't a single subject token is reported as the wrong format.
    /// </summary>
    /// <param name="attributeName">The attribute.</param>
    /// <param name="value">The value.</param>
    [Theory]
    [InlineData(Organization, "acme.corp")]
    [InlineData(Organization, "org*")]
    [InlineData(Organization, "org 01")]
    [InlineData(Organization, "org​01")]
    [InlineData(Subject, "order.12345")]
    [InlineData(Subject, "order>")]
    [InlineData(Subject, "order 12345")]
    [InlineData(Subject, "order﻿")]
    public void TokenAttributeThatIsNotASubjectTokenIsReported(string attributeName, string value)
    {
        var validator = new NatsSubjectValidator();
        var cloudEvent = CreateEvent();
        cloudEvent[attributeName] = value;

        var result = validator.Validate(cloudEvent);

        Assert.Equal([new CloudEventViolation(attributeName, CloudEventViolationKind.InvalidFormat)], result.Violations);
    }

    /// <summary>
    /// Every violation is reported, in the order <c>type</c>, <c>organization</c>, <c>subject</c>.
    /// </summary>
    [Fact]
    public void SeveralViolationsAreReportedInCheckOrder()
    {
        var validator = new NatsSubjectValidator();
        var cloudEvent = CreateEvent();
        cloudEvent.Subject = "order.12345";
        cloudEvent[Organization] = null;
        cloudEvent.Type = "com.other.sales.order.placed.v1";

        var result = validator.Validate(cloudEvent);

        Assert.Equal(
            [
                new CloudEventViolation(Type, CloudEventViolationKind.InvalidFormat),
                new CloudEventViolation(Organization, CloudEventViolationKind.Missing),
                new CloudEventViolation(Subject, CloudEventViolationKind.InvalidFormat),
            ],
            result.Violations);
    }

    /// <summary>
    /// A custom type prefix is the prefix the <c>type</c> must start with.
    /// </summary>
    [Fact]
    public void CustomTypePrefixIsUsed()
    {
        var validator = new NatsSubjectValidator("io.acme.");
        var acme = CreateEvent();
        acme.Type = "io.acme.sales.order.placed.v1";

        Assert.Equal("io.acme.", validator.TypePrefix);
        Assert.True(validator.Validate(acme).IsValid);
        Assert.False(validator.Validate(CreateEvent()).IsValid);
    }

    /// <summary>
    /// A type prefix that isn't one or more subject tokens followed by <c>.</c> is rejected.
    /// </summary>
    /// <param name="typePrefix">The type prefix.</param>
    [Theory]
    [InlineData("")]
    [InlineData("com.escendit")]
    [InlineData(".")]
    [InlineData("com..escendit.")]
    [InlineData("com.esc*ndit.")]
    public void InvalidTypePrefixThrows(string typePrefix)
    {
        var exception = Assert.Throws<ArgumentException>(() => new NatsSubjectValidator(typePrefix));

        Assert.Equal("typePrefix", exception.ParamName);
    }

    /// <summary>
    /// A <see langword="null"/> type prefix is rejected.
    /// </summary>
    [Fact]
    public void NullTypePrefixThrows()
    {
        Assert.Throws<ArgumentNullException>("typePrefix", () => new NatsSubjectValidator(null!));
    }

    /// <summary>
    /// A <see langword="null"/> event is rejected.
    /// </summary>
    [Fact]
    public void NullEventThrows()
    {
        var validator = new NatsSubjectValidator();

        Assert.Throws<ArgumentNullException>("cloudEvent", () => validator.Validate(null!));
    }

    /// <summary>
    /// <see cref="NatsSubjectValidator.IsValidToken(string?)"/> accepts a single subject token, and rejects
    /// <see langword="null"/>, an empty value, and a value with <c>.</c>, a wildcard, whitespace, or an invisible
    /// character.
    /// </summary>
    /// <param name="token">The token.</param>
    /// <param name="expected">Whether the token is valid.</param>
    [Theory]
    [InlineData("org-01", true)]
    [InlineData("order_12345", true)]
    [InlineData("invoice/2026/42", true)]
    [InlineData(null, false)]
    [InlineData("", false)]
    [InlineData("acme.corp", false)]
    [InlineData("*", false)]
    [InlineData(">", false)]
    [InlineData("org 01", false)]
    [InlineData("org\t01", false)]
    [InlineData("org​01", false)]
    public void IsValidTokenMatchesSubjectTokenRules(string? token, bool expected)
    {
        Assert.Equal(expected, NatsSubjectValidator.IsValidToken(token));
    }

    /// <summary>
    /// For an event with a valid envelope, the validator accepts exactly the events whose NATS subject the provider
    /// can build, so the public check and the publish path can't disagree.
    /// </summary>
    /// <param name="type">The CloudEvent <c>type</c>.</param>
    /// <param name="organization">The <c>organization</c> extension.</param>
    /// <param name="subject">The CloudEvent <c>subject</c>.</param>
    [Theory]
    [MemberData(nameof(EventsWithValidEnvelope))]
    public void ValidatorAgreesWithSubjectBuilder(string type, string organization, string subject)
    {
        var validator = new NatsSubjectValidator();
        var builder = new NatsSubjectBuilder();
        var cloudEvent = CreateEvent();
        cloudEvent.Type = type;
        cloudEvent[Organization] = organization;
        cloudEvent.Subject = subject;

        var valid = validator.Validate(cloudEvent).IsValid;
        var built = Record.Exception(() => builder.Build(cloudEvent)) is null;

        Assert.Equal(built, valid);
    }

    /// <summary>
    /// A violation's description names the attribute, but never its value, which can hold the organization or the
    /// aggregate ID.
    /// </summary>
    [Fact]
    public void ViolationDescriptionDoesNotContainValue()
    {
        var validator = new NatsSubjectValidator();
        var cloudEvent = CreateEvent();
        cloudEvent[Organization] = "acme.corp";

        var violation = Assert.Single(validator.Validate(cloudEvent).Violations);

        Assert.Contains(Organization, violation.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("acme.corp", violation.ToString(), StringComparison.Ordinal);
    }

    private static CloudEvent CreateEvent(IEnumerable<CloudEventAttribute>? extensionAttributes = null)
    {
        var cloudEvent = new CloudEvent(CloudEventsSpecVersion.V1_0, extensionAttributes ?? [])
        {
            Id = "0b6f3c1e-2d4a-4f8e-9c7b-5a1d2e3f4a5b",
            Source = new Uri("/sales/orders", UriKind.Relative),
            Type = PlacedType,
            Time = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero),
            DataContentType = "application/json",
            DataSchema = new Uri("https://schemas.escendit.com/sales/order/placed/v1.json"),
            Subject = "order-12345",
        };

        cloudEvent[PartitionKey] = "org-01/sales/order/order-12345";
        if (cloudEvent.GetAttribute(Organization) is null)
        {
            cloudEvent[Organization] = "org-01";
        }

        return cloudEvent;
    }
}
