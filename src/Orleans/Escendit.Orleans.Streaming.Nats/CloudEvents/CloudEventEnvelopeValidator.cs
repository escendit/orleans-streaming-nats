// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using System.Diagnostics;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Conventions;

/// <summary>
/// Checks that a CloudEvent has every attribute the provider needs, and reports every violation, not only the first.
/// </summary>
/// <remarks>
/// <para>
/// The provider checks every event it publishes with this validator, with <c>traceparent</c> optional, and rejects
/// an invalid event with an <see cref="ArgumentException"/>. To check an event the same way before you publish it,
/// use <c>new CloudEventEnvelopeValidator(requireTraceParent: false)</c>. A valid envelope doesn't mean that the
/// event will be published: the provider also checks that the <c>organization</c> is the stream's, that the event
/// maps to the stream, and that its attributes make a valid NATS subject.
/// </para>
/// <para>
/// The validator checks, in this order: <c>id</c>, <c>source</c>, <c>type</c>, <c>time</c>, <c>datacontenttype</c>,
/// <c>dataschema</c>, <c>subject</c>, and the extensions <c>partitionkey</c>, <c>organization</c>,
/// <c>traceparent</c>, and <c>correlationid</c>. <c>traceparent</c> may be missing only when
/// <see cref="RequireTraceParent"/> is <see langword="false"/>; if it's set, it's always checked.
/// </para>
/// <para>
/// <c>correlationid</c> is optional: an event without it is valid, and the validator checks it only when it's set.
/// It has no format rule, because the edge decides the format: any non-blank string is valid, including an id that
/// isn't a W3C <c>traceparent</c>.
/// </para>
/// <para>
/// Every other attribute must be set. The string attributes must not be empty or whitespace only, and the extensions
/// must be strings. The CloudEvents SDK already keeps <c>source</c>, <c>dataschema</c>, and <c>datacontenttype</c>
/// non-empty and gives the core attributes their types, so for those the validator only checks that they're set.
/// <c>specversion</c> isn't checked: the SDK always sets it, and 1.0 is the only version it supports.
/// </para>
/// <para>
/// <c>traceparent</c> must be a W3C Trace Context <c>traceparent</c>, as the CloudEvents Distributed Tracing
/// extension defines it. The validator checks it with <see cref="ActivityContext.TryParse(string, string?, out ActivityContext)"/>,
/// so .NET tracing can always read it: exactly the four version <c>00</c> fields, in lower-case hex, with trace and
/// span IDs that aren't all zeros. <see cref="ActivityContext.TryParse(string, string?, out ActivityContext)"/>
/// doesn't check the <c>-</c> delimiters, so the validator checks them itself.
/// </para>
/// <para>
/// The validator doesn't check other formats, such as the <c>type</c> prefix or subject tokens:
/// <see cref="NatsSubjectValidator"/> checks the values that go into the NATS subject.
/// </para>
/// </remarks>
public sealed class CloudEventEnvelopeValidator
{
    /// <summary>
    /// The delimiter between the fields of a W3C <c>traceparent</c>: <c>{version}-{trace-id}-{parent-id}-{flags}</c>.
    /// </summary>
    private const char TraceParentDelimiter = '-';

    /// <summary>
    /// The index of the delimiter before the trace ID: after the 2-digit version.
    /// </summary>
    private const int TraceIdDelimiterIndex = 2;

    /// <summary>
    /// The index of the delimiter before the parent (span) ID: after the 32-digit trace ID.
    /// </summary>
    private const int SpanIdDelimiterIndex = 35;

    /// <summary>
    /// The index of the delimiter before the flags: after the 16-digit parent ID.
    /// </summary>
    private const int FlagsDelimiterIndex = 52;

    /// <summary>
    /// Initializes a new instance of the <see cref="CloudEventEnvelopeValidator"/> class.
    /// </summary>
    /// <param name="requireTraceParent">Whether <c>traceparent</c> is required. Defaults to <see langword="true"/>.
    /// The provider's publish path passes <see langword="false"/> because it sets a missing <c>traceparent</c>
    /// itself. A <c>traceparent</c> that is set is checked either way.</param>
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
    public CloudEventValidationResult Validate(CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);

        var specVersion = cloudEvent.SpecVersion;
        List<CloudEventViolation>? violations = null;

        CheckString(cloudEvent, specVersion.IdAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.SourceAttribute.Name, ref violations);
        CheckString(cloudEvent, specVersion.TypeAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.TimeAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.DataContentTypeAttribute.Name, ref violations);
        CheckSet(cloudEvent, specVersion.DataSchemaAttribute.Name, ref violations);
        CheckString(cloudEvent, specVersion.SubjectAttribute.Name, ref violations);
        CheckString(cloudEvent, CloudEventAttributes.PartitionKey, ref violations);
        CheckString(cloudEvent, CloudEventAttributes.Organization, ref violations);

        if (RequireTraceParent || cloudEvent[CloudEventAttributes.TraceParent] is not null)
        {
            CheckTraceParent(cloudEvent, ref violations);
        }

        CheckOptionalString(cloudEvent, CloudEventAttributes.CorrelationId, ref violations);

        return CloudEventValidationResult.FromViolations(violations);
    }

    /// <summary>
    /// Checks that an attribute is set to a non-blank string, and adds a violation if it isn't.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <param name="attributeName">The name of the attribute.</param>
    /// <param name="violations">The violations; created when the first violation is added.</param>
    /// <returns>The value if it's a non-blank string; otherwise, <see langword="null"/>.</returns>
    internal static string? CheckString(
        CloudEvent cloudEvent,
        string attributeName,
        ref List<CloudEventViolation>? violations)
    {
        switch (cloudEvent[attributeName])
        {
            case null:
                Add(ref violations, attributeName, CloudEventViolationKind.Missing);
                return null;
            case string value when string.IsNullOrWhiteSpace(value):
                Add(ref violations, attributeName, CloudEventViolationKind.Empty);
                return null;
            case string value:
                return value;
            default:
                Add(ref violations, attributeName, CloudEventViolationKind.WrongType);
                return null;
        }
    }

    /// <summary>
    /// Adds a violation, and creates the list if it's the first.
    /// </summary>
    /// <param name="violations">The violations.</param>
    /// <param name="attributeName">The name of the attribute.</param>
    /// <param name="kind">What is wrong with the attribute.</param>
    internal static void Add(
        ref List<CloudEventViolation>? violations,
        string attributeName,
        CloudEventViolationKind kind) =>
        (violations ??= []).Add(new(attributeName, kind));

    private static void CheckSet(
        CloudEvent cloudEvent,
        string attributeName,
        ref List<CloudEventViolation>? violations)
    {
        if (cloudEvent[attributeName] is null)
        {
            Add(ref violations, attributeName, CloudEventViolationKind.Missing);
        }
    }

    /// <summary>
    /// Checks an optional attribute: if it's set, it must be a non-blank string.
    /// </summary>
    private static void CheckOptionalString(
        CloudEvent cloudEvent,
        string attributeName,
        ref List<CloudEventViolation>? violations)
    {
        if (cloudEvent[attributeName] is not null)
        {
            CheckString(cloudEvent, attributeName, ref violations);
        }
    }

    private static void CheckTraceParent(CloudEvent cloudEvent, ref List<CloudEventViolation>? violations)
    {
        if (CheckString(cloudEvent, CloudEventAttributes.TraceParent, ref violations) is { } traceParent
            && !IsW3CTraceParent(traceParent))
        {
            Add(ref violations, CloudEventAttributes.TraceParent, CloudEventViolationKind.InvalidFormat);
        }
    }

    private static bool IsW3CTraceParent(string traceParent) =>
        ActivityContext.TryParse(traceParent, traceState: null, out _)
        && traceParent[TraceIdDelimiterIndex] == TraceParentDelimiter
        && traceParent[SpanIdDelimiterIndex] == TraceParentDelimiter
        && traceParent[FlagsDelimiterIndex] == TraceParentDelimiter;
}
