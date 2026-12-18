// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Conventions;

/// <summary>
/// Checks that a CloudEvent has every attribute the provider needs, and reports every violation, not only the first.
/// </summary>
/// <remarks>
/// <para>
/// The validator checks, in this order: <c>id</c>, <c>source</c>, <c>type</c>, <c>time</c>, <c>datacontenttype</c>,
/// <c>dataschema</c>, <c>subject</c>, and the extensions <c>partitionkey</c>, <c>organization</c>, and, when
/// <see cref="RequireTraceParent"/> is set, <c>traceparent</c>.
/// </para>
/// <para>
/// Every attribute must be set. The string attributes must not be empty or whitespace only, and the extensions must
/// be strings. The CloudEvents SDK already keeps <c>source</c>, <c>dataschema</c>, and <c>datacontenttype</c>
/// non-empty and gives the core attributes their types, so for those the validator only checks that they're set.
/// <c>specversion</c> isn't checked: the SDK always sets it, and 1.0 is the only version it supports.
/// </para>
/// <para>
/// The validator doesn't check formats, such as the <c>type</c> prefix, subject tokens, or the W3C trace context
/// syntax. <see cref="NatsSubjectBuilder"/> checks the values that go into the NATS subject.
/// </para>
/// </remarks>
internal sealed class CloudEventEnvelopeValidator
{
    /// <summary>
    /// The name of the CloudEvent extension attribute that holds the W3C trace context.
    /// </summary>
    internal const string TraceParentAttribute = "traceparent";

    /// <summary>
    /// Initializes a new instance of the <see cref="CloudEventEnvelopeValidator"/> class.
    /// </summary>
    /// <param name="requireTraceParent">Whether <c>traceparent</c> is required. The publish path passes
    /// <see langword="false"/> because it sets a missing <c>traceparent</c> itself.</param>
    public CloudEventEnvelopeValidator(bool requireTraceParent = true)
    {
        RequireTraceParent = requireTraceParent;
    }

    /// <summary>
    /// Gets a value indicating whether <c>traceparent</c> is required.
    /// </summary>
    /// <value><see langword="true"/> if an event without <c>traceparent</c> is invalid.</value>
    public bool RequireTraceParent { get; }

    /// <summary>
    /// Validates a CloudEvent.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <returns>The result, with every violation in the order the attributes are checked.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="cloudEvent"/> is <see langword="null"/>.</exception>
    public CloudEventEnvelopeValidationResult Validate(CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);

        var specVersion = cloudEvent.SpecVersion;
        List<CloudEventEnvelopeViolation>? violations = null;

        CheckString(cloudEvent, specVersion.IdAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.SourceAttribute.Name, ref violations);
        CheckString(cloudEvent, specVersion.TypeAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.TimeAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.DataContentTypeAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.DataSchemaAttribute.Name, ref violations);
        CheckString(cloudEvent, specVersion.SubjectAttribute.Name, ref violations);
        CheckString(cloudEvent, NatsSubjectBuilder.PartitionKeyAttribute, ref violations);
        CheckString(cloudEvent, NatsSubjectBuilder.OrganizationAttribute, ref violations);

        if (RequireTraceParent)
        {
            CheckString(cloudEvent, TraceParentAttribute, ref violations);
        }

        return CloudEventEnvelopeValidationResult.FromViolations(violations);
    }

    private static void CheckSet(
        CloudEvent cloudEvent,
        string attributeName,
        ref List<CloudEventEnvelopeViolation>? violations)
    {
        if (cloudEvent[attributeName] is null)
        {
            Add(ref violations, attributeName, CloudEventEnvelopeViolationKind.Missing);
        }
    }

    private static void CheckString(
        CloudEvent cloudEvent,
        string attributeName,
        ref List<CloudEventEnvelopeViolation>? violations)
    {
        switch (cloudEvent[attributeName])
        {
            case null:
                Add(ref violations, attributeName, CloudEventEnvelopeViolationKind.Missing);
                break;
            case string value when string.IsNullOrWhiteSpace(value):
                Add(ref violations, attributeName, CloudEventEnvelopeViolationKind.Empty);
                break;
            case string:
                break;
            default:
                Add(ref violations, attributeName, CloudEventEnvelopeViolationKind.WrongType);
                break;
        }
    }

    private static void Add(
        ref List<CloudEventEnvelopeViolation>? violations,
        string attributeName,
        CloudEventEnvelopeViolationKind kind) =>
        (violations ??= []).Add(new(attributeName, kind));
}
