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
}
