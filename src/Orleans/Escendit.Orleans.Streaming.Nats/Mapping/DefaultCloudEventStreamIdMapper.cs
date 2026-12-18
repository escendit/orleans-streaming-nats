// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Mapping;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Conventions;
using global::Orleans.Runtime;

/// <summary>
/// The default <see cref="ICloudEventStreamIdMapper"/>: one stream namespace per event type, and one stream key per
/// aggregate.
/// </summary>
/// <remarks>
/// <para>
/// The namespace is the CloudEvent <c>type</c> without <see cref="TypePrefix"/>: <c>{domain}.{entity}.{event}.v{major}</c>.
/// The key is <c>{organization}/{aggregate-id}</c>: the <c>organization</c> extension and the CloudEvent
/// <c>subject</c>. For example, <c>com.escendit.sales.order.placed.v1</c> with organization <c>org-01</c> and subject
/// <c>order-12345</c> maps to the namespace <c>sales.order.placed.v1</c> and the key <c>org-01/order-12345</c>.
/// </para>
/// <para>
/// A grain that wants several event types of an aggregate, such as <c>placed</c> and <c>paid</c>, subscribes to one
/// stream per event type. All event types of an aggregate share a partition, so they are delivered from the same
/// queue.
/// </para>
/// <para>
/// The type, the organization, and the subject follow the rules of the NATS subject, so an event this mapper accepts
/// has a valid subject. The event type and the organization must also not contain <c>/</c>: Orleans writes a stream
/// ID as <c>{namespace}/{key}</c> and parses it back at the first <c>/</c>, and the key splits back at its first
/// <c>/</c>. The aggregate ID may contain <c>/</c>.
/// </para>
/// </remarks>
public sealed class DefaultCloudEventStreamIdMapper : ICloudEventStreamIdMapper
{
    /// <summary>
    /// Initializes a new instance of the <see cref="DefaultCloudEventStreamIdMapper"/> class.
    /// </summary>
    /// <param name="typePrefix">The prefix every CloudEvent <c>type</c> must start with: one or more
    /// <c>.</c>-separated subject tokens followed by <c>.</c>. Defaults to <c>com.escendit.</c>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="typePrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="typePrefix"/> is invalid.</exception>
    public DefaultCloudEventStreamIdMapper(string typePrefix = NatsStreamOptions.DefaultTypePrefix)
    {
        ArgumentNullException.ThrowIfNull(typePrefix);

        var violation = NatsSubjectBuilder.GetTypePrefixViolation(typePrefix);
        if (violation is not null)
        {
            throw new ArgumentException($"Type prefix '{typePrefix}' {violation}.", nameof(typePrefix));
        }

        TypePrefix = typePrefix;
    }

    /// <summary>
    /// Gets the type prefix.
    /// </summary>
    /// <value>The prefix every CloudEvent <c>type</c> must start with, for example <c>com.escendit.</c>.</value>
    public string TypePrefix { get; }

    /// <inheritdoc />
    /// <exception cref="ArgumentException">The <c>type</c>, <c>organization</c>, or <c>subject</c> is missing or not
    /// a string; the type doesn't start with <see cref="TypePrefix"/> or isn't
    /// <c>{domain}.{entity}.{event}.v{major}</c>; the organization or the subject isn't a valid subject token; or the
    /// event type or the organization contains <c>/</c>.</exception>
    public StreamId GetStreamId(CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);

        var type = CloudEventAttributes.GetRequiredString(cloudEvent, cloudEvent.SpecVersion.TypeAttribute.Name);
        var organization = CloudEventAttributes.GetRequiredString(cloudEvent, CloudEventAttributes.Organization);
        var subject = CloudEventAttributes.GetRequiredString(cloudEvent, cloudEvent.SpecVersion.SubjectAttribute.Name);

        var eventType = NatsEventType.Parse(type, TypePrefix, nameof(cloudEvent));

        // Orleans writes a StreamId as '{namespace}/{key}' and parses it back at the first '/'.
        if (eventType.Contains(NatsStreamKey.Separator))
        {
            throw new ArgumentException(
                $"CloudEvent type '{type}' must not contain '{NatsStreamKey.Separator}' after the type prefix.",
                nameof(cloudEvent));
        }

        ThrowIfInvalidToken(CloudEventAttributes.Organization, organization, nameof(cloudEvent));
        if (organization.Contains(NatsStreamKey.Separator, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"CloudEvent attribute '{CloudEventAttributes.Organization}' must not contain '{NatsStreamKey.Separator}'.",
                nameof(cloudEvent));
        }

        ThrowIfInvalidToken(cloudEvent.SpecVersion.SubjectAttribute.Name, subject, nameof(cloudEvent));

        return StreamId.Create(eventType.ToString(), NatsStreamKey.Format(organization, subject));
    }

    private static void ThrowIfInvalidToken(string attributeName, string value, string paramName)
    {
        var violation = SubjectToken.GetViolation(value);
        if (violation is not null)
        {
            throw new ArgumentException(
                $"CloudEvent attribute '{attributeName}' is not a valid subject token: it {violation}.",
                paramName);
        }
    }
}
