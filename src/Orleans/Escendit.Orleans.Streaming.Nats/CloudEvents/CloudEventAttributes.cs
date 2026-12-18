// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using CloudNative.CloudEvents;
using CloudNative.CloudEvents.Extensions;

/// <summary>
/// The CloudEvent extension attributes the provider knows: their names, and the attributes with their types.
/// </summary>
/// <remarks>
/// Decoding passes <see cref="KnownExtensions"/> to the CloudEvents SDK, so an extension comes back with its type
/// (for example, <c>dataref</c> as a URI reference) instead of as a string.
/// </remarks>
internal static class CloudEventAttributes
{
    /// <summary>
    /// The name of the extension that holds the partition key.
    /// </summary>
    internal const string PartitionKey = "partitionkey";

    /// <summary>
    /// The name of the extension that holds the organization.
    /// </summary>
    internal const string Organization = "organization";

    /// <summary>
    /// The name of the extension that holds the W3C trace context (CloudEvents Distributed Tracing extension).
    /// </summary>
    internal const string TraceParent = "traceparent";

    /// <summary>
    /// The name of the extension that holds the W3C trace state (CloudEvents Distributed Tracing extension).
    /// </summary>
    internal const string TraceState = "tracestate";

    /// <summary>
    /// The name of the extension that holds the correlation ID of the request that caused the event.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The edge sets the correlation ID when a request enters the platform, for example from an incoming
    /// <c>X-Correlation-Id</c> header, and every event the request causes carries it unchanged. The edge decides its
    /// format; it's a non-blank string.
    /// </para>
    /// <para>
    /// It isn't the trace ID. <see cref="TraceParent"/> holds only a W3C Trace Context <c>traceparent</c>: the edge
    /// starts or continues a W3C trace, and a correlation ID that isn't W3C never goes into <c>traceparent</c>.
    /// </para>
    /// <para>
    /// It isn't the causation ID either. <see cref="CausationId"/> names the event or command that directly caused
    /// this event, so it changes at every step; the correlation ID stays the same along the whole chain.
    /// </para>
    /// <para>
    /// It's optional. When an event doesn't have one, the provider leaves it out; it doesn't make one up or fall back
    /// to the trace ID.
    /// </para>
    /// </remarks>
    internal const string CorrelationId = "correlationid";

    /// <summary>
    /// The name of the extension that holds the ID of the event or command that caused the event.
    /// </summary>
    internal const string CausationId = "causationid";

    /// <summary>
    /// The name of the extension that holds the type of principal that caused the event (CloudEvents Auth Context
    /// extension).
    /// </summary>
    internal const string AuthType = "authtype";

    /// <summary>
    /// The name of the extension that holds the ID of the principal that caused the event (CloudEvents Auth Context
    /// extension).
    /// </summary>
    internal const string AuthId = "authid";

    /// <summary>
    /// The name of the extension that references the event data when it's stored elsewhere (CloudEvents Dataref
    /// extension).
    /// </summary>
    internal const string DataRef = "dataref";

    /// <summary>
    /// Gets every extension attribute the provider knows. <c>partitionkey</c> is the CloudEvents SDK's
    /// <see cref="Partitioning.PartitionKeyAttribute"/>; <c>dataref</c> is a URI reference; the others are strings.
    /// </summary>
    /// <value>The attributes.</value>
    public static IReadOnlyList<CloudEventAttribute> KnownExtensions { get; } =
    [
        Partitioning.PartitionKeyAttribute,
        CloudEventAttribute.CreateExtension(Organization, CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension(TraceParent, CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension(TraceState, CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension(CorrelationId, CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension(CausationId, CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension(AuthType, CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension(AuthId, CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension(DataRef, CloudEventAttributeType.UriReference),
    ];

    /// <summary>
    /// Returns the value of a CloudEvent attribute that must be set and must be a string.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <param name="attributeName">The name of the attribute.</param>
    /// <returns>The value.</returns>
    /// <exception cref="ArgumentException">The attribute is missing or not a string.</exception>
    internal static string GetRequiredString(CloudEvent cloudEvent, string attributeName) =>
        cloudEvent[attributeName] switch
        {
            string value => value,
            null => throw new ArgumentException(
                $"CloudEvent attribute '{attributeName}' is required.",
                nameof(cloudEvent)),
            _ => throw new ArgumentException(
                $"CloudEvent attribute '{attributeName}' must be a string.",
                nameof(cloudEvent)),
        };
}
