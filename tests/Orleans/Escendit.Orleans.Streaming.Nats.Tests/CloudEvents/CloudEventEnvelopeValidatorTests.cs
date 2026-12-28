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
    private const string CorrelationId = "correlationid";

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
    /// Gets <c>traceparent</c> values in the W3C Trace Context format.
    /// </summary>
    /// <returns>The values.</returns>
    public static TheoryData<string> W3CTraceParents() =>
    [
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
    ];

    /// <summary>
    /// Gets non-blank <c>traceparent</c> values that aren't in the W3C Trace Context format.
    /// </summary>
    /// <returns>The values.</returns>
    public static TheoryData<string> NonW3CTraceParents() =>
    [
        "42",
        "0b6f3c1e-2d4a-4f8e-9c7b-5a1d2e3f4a5b",
        "00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01",
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1",
        "00_4bf92f3577b34da6a3ce929d0e0e4736_00f067aa0ba902b7_01",
        "00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-",
        " 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    ];

    /// <summary>
    /// Gets <c>correlationid</c> values in different formats. The edge decides the format, so the validator accepts
    /// any non-blank string, including one that isn't a W3C <c>traceparent</c>.
    /// </summary>
    /// <returns>The values.</returns>
    public static TheoryData<string> CorrelationIds() =>
    [
        "req-7f3a",
        "0b6f3c1e-2d4a-4f8e-9c7b-5a1d2e3f4a5b",
        "01JFQ0ZB7G8T3V5X9K2M4N6P8R",
        "42",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    ];

    /// <summary>
    /// Gets the types a publisher outside this assembly uses to check an event before it publishes it.
    /// </summary>
    /// <returns>The types.</returns>
    public static TheoryData<Type> ValidationTypes() =>
    [
        typeof(CloudEventEnvelopeValidator),
        typeof(CloudEventValidationResult),
        typeof(CloudEventViolation),
        typeof(CloudEventViolationKind),
    ];

    /// <summary>
    /// Gets the name of every violation kind, so a kind that is added later gets a case in
    /// <see cref="EveryViolationKindIsReported(string)"/>.
    /// </summary>
    /// <returns>The kind names.</returns>
    public static TheoryData<string> ViolationKinds() => [.. Enum.GetNames<CloudEventViolationKind>()];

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
        Assert.Equal(new CloudEventViolation(attributeName, CloudEventViolationKind.Missing), violation);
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
        Assert.Equal(new CloudEventViolation(attributeName, CloudEventViolationKind.Empty), violation);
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
        Assert.Equal(new CloudEventViolation(attributeName, CloudEventViolationKind.WrongType), violation);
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
                new CloudEventViolation(Id, CloudEventViolationKind.Missing),
                new CloudEventViolation(Subject, CloudEventViolationKind.Missing),
                new CloudEventViolation(Organization, CloudEventViolationKind.Missing),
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
            RequiredAttributes().Select(row => new CloudEventViolation(row.Data, CloudEventViolationKind.Missing)),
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
        Assert.Equal(new CloudEventViolation(PartitionKey, CloudEventViolationKind.Missing), violation);
    }

    /// <summary>
    /// A <c>traceparent</c> in the W3C Trace Context format is valid.
    /// </summary>
    /// <param name="traceParent">The <c>traceparent</c>.</param>
    [Theory]
    [MemberData(nameof(W3CTraceParents))]
    public void W3CTraceParentIsValid(string traceParent)
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = traceParent;

        var result = validator.Validate(cloudEvent);

        Assert.True(result.IsValid);
    }

    /// <summary>
    /// A <c>traceparent</c> that isn't in the W3C Trace Context format is reported as invalid format.
    /// </summary>
    /// <param name="traceParent">The <c>traceparent</c>.</param>
    [Theory]
    [MemberData(nameof(NonW3CTraceParents))]
    public void NonW3CTraceParentIsReported(string traceParent)
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = traceParent;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventViolation(TraceParent, CloudEventViolationKind.InvalidFormat), violation);
    }

    /// <summary>
    /// When <c>traceparent</c> isn't required but is set, it must still be a W3C <c>traceparent</c>.
    /// </summary>
    /// <param name="traceParent">The <c>traceparent</c>.</param>
    [Theory]
    [MemberData(nameof(NonW3CTraceParents))]
    public void NonW3CTraceParentIsReportedWhenNotRequired(string traceParent)
    {
        var validator = new CloudEventEnvelopeValidator(requireTraceParent: false);
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = traceParent;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventViolation(TraceParent, CloudEventViolationKind.InvalidFormat), violation);
    }

    /// <summary>
    /// When <c>traceparent</c> isn't required but is set to a blank string, it's reported as empty.
    /// </summary>
    [Fact]
    public void BlankTraceParentIsReportedWhenNotRequired()
    {
        var validator = new CloudEventEnvelopeValidator(requireTraceParent: false);
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = " ";

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventViolation(TraceParent, CloudEventViolationKind.Empty), violation);
    }

    /// <summary>
    /// When <c>traceparent</c> isn't required but is set to a value that isn't a string, it's reported as the wrong
    /// type.
    /// </summary>
    [Fact]
    public void TraceParentWithWrongTypeIsReportedWhenNotRequired()
    {
        var validator = new CloudEventEnvelopeValidator(requireTraceParent: false);
        var extension = CloudEventAttribute.CreateExtension(TraceParent, CloudEventAttributeType.Integer);
        var cloudEvent = CreateCompleteEvent([extension]);
        cloudEvent[extension] = 6;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventViolation(TraceParent, CloudEventViolationKind.WrongType), violation);
    }

    /// <summary>
    /// An invalid-format violation's description doesn't contain the attribute's value.
    /// </summary>
    [Fact]
    public void InvalidFormatDescriptionDoesNotContainValue()
    {
        const string value = "correlation-424242";
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = value;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.DoesNotContain(value, violation.ToString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// A violation's description names the attribute and the problem, but never the attribute's value.
    /// </summary>
    /// <param name="kind">The name of the kind of violation; the enum is internal, so a public test can't take it.</param>
    /// <param name="expected">The expected description.</param>
    [Theory]
    [InlineData(nameof(CloudEventViolationKind.Missing), "CloudEvent attribute 'partitionkey' is missing.")]
    [InlineData(nameof(CloudEventViolationKind.Empty), "CloudEvent attribute 'partitionkey' is empty.")]
    [InlineData(nameof(CloudEventViolationKind.WrongType), "CloudEvent attribute 'partitionkey' has the wrong type.")]
    [InlineData(nameof(CloudEventViolationKind.InvalidFormat), "CloudEvent attribute 'partitionkey' has the wrong format.")]
    public void ViolationDescriptionNamesAttributeAndProblem(string kind, string expected)
    {
        var violation = new CloudEventViolation(PartitionKey, Enum.Parse<CloudEventViolationKind>(kind));

        Assert.Equal(expected, violation.ToString());
    }

    /// <summary>
    /// A violation with an undefined kind is still described, without throwing.
    /// </summary>
    [Fact]
    public void UndefinedViolationKindIsDescribedAsInvalid()
    {
        var violation = new CloudEventViolation(PartitionKey, (CloudEventViolationKind)99);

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

    /// <summary>
    /// An event with a <c>correlationid</c> is valid, whatever the id's format.
    /// </summary>
    /// <param name="correlationId">The <c>correlationid</c>.</param>
    [Theory]
    [MemberData(nameof(CorrelationIds))]
    public void CorrelationIdIsValid(string correlationId)
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[CorrelationId] = correlationId;

        var result = validator.Validate(cloudEvent);

        Assert.True(result.IsValid);
    }

    /// <summary>
    /// <c>correlationid</c> is optional: an event without it is valid, whether <c>traceparent</c> is required or not.
    /// </summary>
    /// <param name="requireTraceParent">Whether <c>traceparent</c> is required.</param>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void MissingCorrelationIdIsValid(bool requireTraceParent)
    {
        var validator = new CloudEventEnvelopeValidator(requireTraceParent);
        var cloudEvent = CreateCompleteEvent();

        var result = validator.Validate(cloudEvent);

        Assert.Null(cloudEvent[CorrelationId]);
        Assert.True(result.IsValid);
    }

    /// <summary>
    /// A <c>correlationid</c> that is set to an empty or whitespace-only string is reported as empty.
    /// </summary>
    /// <param name="value">The blank value.</param>
    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("  ")]
    public void BlankCorrelationIdIsReported(string value)
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[CorrelationId] = value;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventViolation(CorrelationId, CloudEventViolationKind.Empty), violation);
    }

    /// <summary>
    /// A <c>correlationid</c> that isn't a string is reported as the wrong type.
    /// </summary>
    [Fact]
    public void CorrelationIdWithWrongTypeIsReported()
    {
        var validator = new CloudEventEnvelopeValidator();
        var extension = CloudEventAttribute.CreateExtension(CorrelationId, CloudEventAttributeType.Integer);
        var cloudEvent = CreateCompleteEvent([extension]);
        cloudEvent[extension] = 6;

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventViolation(CorrelationId, CloudEventViolationKind.WrongType), violation);
    }

    /// <summary>
    /// When <c>traceparent</c> isn't required, a <c>correlationid</c> that is set is still checked.
    /// </summary>
    [Fact]
    public void CorrelationIdIsCheckedWhenTraceParentIsNotRequired()
    {
        var validator = new CloudEventEnvelopeValidator(requireTraceParent: false);
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = null;
        cloudEvent[CorrelationId] = " ";

        var result = validator.Validate(cloudEvent);

        var violation = Assert.Single(result.Violations);
        Assert.Equal(new CloudEventViolation(CorrelationId, CloudEventViolationKind.Empty), violation);
    }

    /// <summary>
    /// A <c>correlationid</c> violation is reported after a <c>traceparent</c> violation, in the validator's fixed
    /// order.
    /// </summary>
    [Fact]
    public void CorrelationIdViolationIsReportedAfterTraceParent()
    {
        var validator = new CloudEventEnvelopeValidator();
        var cloudEvent = CreateCompleteEvent();
        cloudEvent[TraceParent] = "42";
        cloudEvent[CorrelationId] = " ";

        var result = validator.Validate(cloudEvent);

        Assert.Equal(
            [
                new CloudEventViolation(TraceParent, CloudEventViolationKind.InvalidFormat),
                new CloudEventViolation(CorrelationId, CloudEventViolationKind.Empty),
            ],
            result.Violations);
    }

    /// <summary>
    /// The validator and its result types are public, so a publisher can check an event before it publishes it.
    /// </summary>
    /// <param name="type">The type.</param>
    [Theory]
    [MemberData(nameof(ValidationTypes))]
    public void ValidationTypeIsPublic(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);

        Assert.True(type.IsPublic, $"{type.Name} must be public.");
    }

    /// <summary>
    /// Every violation kind is reported for an event that has that problem, and only for that attribute.
    /// </summary>
    /// <param name="kindName">The name of the kind.</param>
    [Theory]
    [MemberData(nameof(ViolationKinds))]
    public void EveryViolationKindIsReported(string kindName)
    {
        var validator = new CloudEventEnvelopeValidator();
        var kind = Enum.Parse<CloudEventViolationKind>(kindName);
        var (cloudEvent, attributeName) = CreateEventWith(kind);

        var result = validator.Validate(cloudEvent);

        Assert.Equal([new CloudEventViolation(attributeName, kind)], result.Violations);
    }

    /// <summary>
    /// Creates an event with one violation of a kind.
    /// </summary>
    /// <returns>The event, and the attribute that has the violation.</returns>
    private static (CloudEvent CloudEvent, string AttributeName) CreateEventWith(CloudEventViolationKind kind)
    {
        switch (kind)
        {
            case CloudEventViolationKind.Missing:
                {
                    var cloudEvent = CreateCompleteEvent();
                    cloudEvent[PartitionKey] = null;
                    return (cloudEvent, PartitionKey);
                }

            case CloudEventViolationKind.Empty:
                {
                    var cloudEvent = CreateCompleteEvent();
                    cloudEvent[Organization] = " ";
                    return (cloudEvent, Organization);
                }

            case CloudEventViolationKind.WrongType:
                {
                    var extension = CloudEventAttribute.CreateExtension(PartitionKey, CloudEventAttributeType.Integer);
                    var cloudEvent = CreateCompleteEvent([extension]);
                    cloudEvent[extension] = 6;
                    return (cloudEvent, PartitionKey);
                }

            case CloudEventViolationKind.InvalidFormat:
                {
                    var cloudEvent = CreateCompleteEvent();
                    cloudEvent[TraceParent] = "42";
                    return (cloudEvent, TraceParent);
                }

            default:
                throw new ArgumentOutOfRangeException(nameof(kind), kind, "Add an event for the new violation kind.");
        }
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
