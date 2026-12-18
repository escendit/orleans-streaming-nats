// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.CloudEvents;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Xunit;

/// <summary>
/// Tests for <see cref="CloudEventEnvelopeValidator"/>.
/// </summary>
public class CloudEventEnvelopeValidatorTests
{
    private const string Id = "id";
    private const string Source = "source";
    private const string Type = "type";
    private const string Time = "time";
    private const string DataContentType = "datacontenttype";
    private const string DataSchema = "dataschema";
    private const string Subject = "subject";
    private const string PartitionKey = "partitionkey";
    private const string Organization = "organization";
    private const string TraceParent = "traceparent";

    /// <summary>
    /// Gets every attribute the validator requires by default, in the order it reports them.
    /// </summary>
    /// <returns>The attribute names.</returns>
    public static TheoryData<string> RequiredAttributes() =>
    [
        Id,
        Source,
        Type,
        Time,
        DataContentType,
        DataSchema,
        Subject,
        PartitionKey,
        Organization,
        TraceParent,
    ];

    /// <summary>
    /// Gets the required string attributes that the CloudEvents SDK lets a caller set to a blank string.
    /// </summary>
    /// <returns>The attribute names.</returns>
    public static TheoryData<string> BlankableStringAttributes() =>
    [
        Id,
        Type,
        Subject,
        PartitionKey,
        Organization,
        TraceParent,
    ];

    /// <summary>
    /// Gets each blankable string attribute with blank values the CloudEvents SDK accepts: whitespace only for
    /// every attribute (the SDK rejects control characters such as tab), and an empty string for the extensions
    /// (the SDK rejects it for <c>id</c>, <c>type</c>, and <c>subject</c>).
    /// </summary>
    /// <returns>The attribute names and blank values.</returns>
    public static TheoryData<string, string> BlankStringAttributeValues()
    {
        var data = new TheoryData<string, string>();
        foreach (var row in BlankableStringAttributes())
        {
            data.Add(row.Data, " ");
            data.Add(row.Data, "  ");
        }

        data.Add(PartitionKey, string.Empty);
        data.Add(Organization, string.Empty);
        data.Add(TraceParent, string.Empty);

        return data;
    }

    /// <summary>
    /// Gets required attributes and empty values that the CloudEvents SDK itself rejects. For <c>source</c>,
    /// <c>dataschema</c>, and <c>datacontenttype</c> the validator relies on this and only checks that they're set.
    /// </summary>
    /// <returns>The attribute names and an empty value of the attribute's type.</returns>
    public static TheoryData<string, object> AttributesTheSdkKeepsNonEmpty() => new()
    {
        { Source, new Uri(string.Empty, UriKind.Relative) },
        { DataSchema, new Uri(string.Empty, UriKind.Relative) },
        { DataContentType, " " },
        { Id, string.Empty },
        { Type, string.Empty },
        { Subject, string.Empty },
    };

    /// <summary>
    /// Gets the required extension attributes, which can hold a value of the wrong type.
    /// </summary>
    /// <returns>The attribute names.</returns>
    public static TheoryData<string> ExtensionAttributes() =>
    [
        PartitionKey,
        Organization,
        TraceParent,
    ];

    /// <summary>
    /// An event with every required attribute is valid.
    /// </summary>
    [Fact]
    public void CompleteEventIsValid()
    {
        var validator = new CloudEventEnvelopeValidator();

        var result = validator.Validate(CreateCompleteEvent());

        Assert.True(result.IsValid);
        Assert.Empty(result.Violations);
    }

    /// <summary>
    /// A missing required attribute makes the event invalid, and the violation names that attribute.
    /// </summary>
    /// <param name="attributeName">The attribute to remove.</param>
    [Theory]
    [MemberData(nameof(RequiredAttributes))]
    public void MissingAttributeIsReported(string attributeName)
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[attributeName] = null;

        var result = validator.Validate(cloudEvent);

        Assert.False(result.IsValid);
        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventEnvelopeViolation(attributeName, CloudEventEnvelopeViolationKind.Missing), violation);
    }

    /// <summary>
    /// An empty or whitespace-only string attribute is reported as empty.
    /// </summary>
    /// <param name="attributeName">The attribute to set.</param>
    /// <param name="value">The blank value.</param>
    [Theory]
    [MemberData(nameof(BlankStringAttributeValues))]
    public void BlankStringAttributeIsReported(string attributeName, string value)
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[attributeName] = value;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventEnvelopeViolation(attributeName, CloudEventEnvelopeViolationKind.Empty), violation);
    }

    /// <summary>
    /// The CloudEvents SDK rejects an empty value for these attributes, so an event can't carry one. The validator
    /// relies on this for <c>source</c>, <c>dataschema</c>, and <c>datacontenttype</c>; this test fails if a new SDK
    /// version stops rejecting them.
    /// </summary>
    /// <param name="attributeName">The attribute to set.</param>
    /// <param name="emptyValue">An empty value of the attribute's type.</param>
    [Theory]
    [MemberData(nameof(AttributesTheSdkKeepsNonEmpty))]
    public void SdkRejectsEmptyValue(string attributeName, object emptyValue)
    {
        var cloudEvent = CreateCompleteEvent();

        // "value" is the parameter name of the SDK's indexer setter.
        Assert.Throws<ArgumentException>("value", () => cloudEvent[attributeName] = emptyValue);
    }

    /// <summary>
    /// An extension attribute that isn't a string is reported as the wrong type.
    /// </summary>
    /// <param name="attributeName">The extension attribute.</param>
    [Theory]
    [MemberData(nameof(ExtensionAttributes))]
    public void ExtensionWithWrongTypeIsReported(string attributeName)
    {
        var validator = new CloudEventEnvelopeValidator();
        var extension = CloudEventAttribute.CreateExtension(attributeName, CloudEventAttributeType.Integer);
        var cloudEvent = CreateCompleteEvent([extension]);
        cloudEvent[extension] = 6;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventEnvelopeViolation(attributeName, CloudEventEnvelopeViolationKind.WrongType), violation);
    }

    /// <summary>
    /// Every missing attribute is reported, not only the first, in the validator's fixed order.
    /// </summary>
    [Fact]
    public void SeveralMissingAttributesAreAllReported()
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[Organization] = null;
        cloudEvent[Id] = null;
        cloudEvent[Subject] = null;

        var result = validator.Validate(cloudEvent);

        Assert.False(result.IsValid);
        Assert.Equal(
            [
                new CloudEventEnvelopeViolation(Id, CloudEventEnvelopeViolationKind.Missing),
                new CloudEventEnvelopeViolation(Subject, CloudEventEnvelopeViolationKind.Missing),
                new CloudEventEnvelopeViolation(Organization, CloudEventEnvelopeViolationKind.Missing),
            ],
            result.Violations);
    }

    /// <summary>
    /// An event with only its spec version reports every required attribute as missing.
    /// </summary>
    [Fact]
    public void EventWithOnlySpecVersionReportsEveryRequiredAttribute()
    {
        var validator = new CloudEventEnvelopeValidator();

        var result = validator.Validate(new CloudEvent());

        Assert.Equal(
            RequiredAttributes().Select(row => new CloudEventEnvelopeViolation(row.Data, CloudEventEnvelopeViolationKind.Missing)),
            result.Violations);
    }

    /// <summary>
    /// <c>traceparent</c> is required by default.
    /// </summary>
    [Fact]
    public void RequiresTraceParentByDefault()
    {
        var validator = new CloudEventEnvelopeValidator();

        Assert.True(validator.RequireTraceParent);
    }

    /// <summary>
    /// When <c>traceparent</c> isn't required, an event without it is valid.
    /// </summary>
    [Fact]
    public void TraceParentIsOptionalWhenNotRequired()
    {
        var validator = new CloudEventEnvelopeValidator(requireTraceParent: false);
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = null;

        var result = validator.Validate(cloudEvent);

        Assert.False(validator.RequireTraceParent);
        Assert.True(result.IsValid);
    }

    /// <summary>
    /// When <c>traceparent</c> isn't required, the other attributes are still checked.
    /// </summary>
    [Fact]
    public void OtherAttributesAreCheckedWhenTraceParentIsNotRequired()
    {
        var validator = new CloudEventEnvelopeValidator(requireTraceParent: false);
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = null;
        cloudEvent[PartitionKey] = null;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventEnvelopeViolation(PartitionKey, CloudEventEnvelopeViolationKind.Missing), violation);
    }

    /// <summary>
    /// A violation's description names the attribute and the problem, but never the attribute's value.
    /// </summary>
    /// <param name="kind">The name of the kind of violation; the enum is internal, so a public test can't take it.</param>
    /// <param name="expected">The expected description.</param>
    [Theory]
    [InlineData(nameof(CloudEventEnvelopeViolationKind.Missing), "CloudEvent attribute 'partitionkey' is missing.")]
    [InlineData(nameof(CloudEventEnvelopeViolationKind.Empty), "CloudEvent attribute 'partitionkey' is empty.")]
    [InlineData(nameof(CloudEventEnvelopeViolationKind.WrongType), "CloudEvent attribute 'partitionkey' has the wrong type.")]
    public void ViolationDescriptionNamesAttributeAndProblem(string kind, string expected)
    {
        var violation = new CloudEventEnvelopeViolation(PartitionKey, Enum.Parse<CloudEventEnvelopeViolationKind>(kind));

        Assert.Equal(expected, violation.ToString());
    }

    /// <summary>
    /// A violation with an undefined kind is still described, without throwing.
    /// </summary>
    [Fact]
    public void UndefinedViolationKindIsDescribedAsInvalid()
    {
        var violation = new CloudEventEnvelopeViolation(PartitionKey, (CloudEventEnvelopeViolationKind)99);

        Assert.Equal("CloudEvent attribute 'partitionkey' is invalid.", violation.ToString());
    }

    /// <summary>
    /// A wrong-type violation's description doesn't contain the attribute's value.
    /// </summary>
    [Fact]
    public void ViolationDescriptionDoesNotContainValue()
    {
        const int secret = 424242;
        var validator = new CloudEventEnvelopeValidator();
        var extension = CloudEventAttribute.CreateExtension(Organization, CloudEventAttributeType.Integer);
        var cloudEvent = CreateCompleteEvent([extension]);
        cloudEvent[extension] = secret;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.DoesNotContain("424242", violation.ToString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// A <see langword="null"/> event throws.
    /// </summary>
    [Fact]
    public void NullEventThrows()
    {
        var validator = new CloudEventEnvelopeValidator();

        Assert.Throws<ArgumentNullException>("cloudEvent", () => validator.Validate(null!));
    }

    private static CloudEvent CreateCompleteEvent(IEnumerable<CloudEventAttribute>? extensionAttributes = null)
    {
        var cloudEvent = new CloudEvent(CloudEventsSpecVersion.V1_0, extensionAttributes ?? [])
        {
            Id = "0b6f3c1e-2d4a-4f8e-9c7b-5a1d2e3f4a5b",
            Source = new Uri("/sales/orders", UriKind.Relative),
            Type = "com.escendit.sales.order.placed.v1",
            Time = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero),
            DataContentType = "application/json",
            DataSchema = new Uri("https://schemas.escendit.com/sales/order/placed/v1.json"),
            Subject = "order-12345",
        };

        SetIfUnset(cloudEvent, PartitionKey, "org-01/sales/order/order-12345");
        SetIfUnset(cloudEvent, Organization, "org-01");
        SetIfUnset(cloudEvent, TraceParent, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");

        return cloudEvent;
    }

    /// <summary>
    /// Sets a string extension, unless the test registered it with another type; the test sets that one itself.
    /// </summary>
    private static void SetIfUnset(CloudEvent cloudEvent, string attributeName, string value)
    {
        if (cloudEvent.GetAttribute(attributeName) is null)
        {
            cloudEvent[attributeName] = value;
        }
    }
}
