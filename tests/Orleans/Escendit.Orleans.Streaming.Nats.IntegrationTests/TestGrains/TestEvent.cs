// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using global::Orleans;

/// <summary>
/// The attributes of a CloudEvent that a test passes to <see cref="IEventProducerGrain"/>. The grain builds the
/// <see cref="CloudNative.CloudEvents.CloudEvent"/> itself (see <see cref="TestCloudEvents"/>), so the call from the
/// test to the grain doesn't depend on how Orleans serializes CloudEvents.
/// </summary>
/// <param name="Id">The <c>id</c>.</param>
/// <param name="Type">The <c>type</c>, for example <c>com.escendit.sales.order.placed.v1</c>.</param>
/// <param name="Organization">The <c>organization</c> extension.</param>
/// <param name="Subject">The <c>subject</c>: the aggregate ID.</param>
/// <param name="PartitionKey">The <c>partitionkey</c> extension.</param>
/// <param name="Data">The JSON data.</param>
/// <param name="TraceParent">The <c>traceparent</c> extension, if any.</param>
[GenerateSerializer]
[Alias("Escendit.Orleans.Streaming.Nats.IntegrationTests.TestEvent")]
public sealed record TestEvent(
    [property: Id(0)] string Id,
    [property: Id(1)] string Type,
    [property: Id(2)] string Organization,
    [property: Id(3)] string Subject,
    [property: Id(4)] string PartitionKey,
    [property: Id(5)] string Data,
    [property: Id(6)] string? TraceParent = null)
{
    /// <summary>
    /// The type prefix of the provider's default options.
    /// </summary>
    public const string TypePrefix = "com.escendit.";

    /// <summary>
    /// The default event type.
    /// </summary>
    public const string PlacedType = TypePrefix + "sales.order.placed.v1";

    /// <summary>
    /// The namespace of the events that <see cref="ImplicitEventConsumerGrain"/> subscribes to implicitly. Only the
    /// tests that use that grain publish it, so other tests never activate the grain.
    /// </summary>
    public const string RestartedNamespace = "sales.order.restarted.v1";

    /// <summary>
    /// The type of the events in <see cref="RestartedNamespace"/>.
    /// </summary>
    public const string RestartedType = TypePrefix + RestartedNamespace;

    /// <summary>
    /// The default organization.
    /// </summary>
    public const string DefaultOrganization = "org-01";

    /// <summary>
    /// Gets the namespace of the stream the event maps to: the type without the type prefix.
    /// </summary>
    /// <value>The namespace, for example <c>sales.order.placed.v1</c>.</value>
    public string StreamNamespace => Type[TypePrefix.Length..];

    /// <summary>
    /// Gets the key of the stream the event maps to: <c>{organization}/{subject}</c>.
    /// </summary>
    /// <value>The key, for example <c>org-01/order-1</c>.</value>
    public string StreamKey => $"{Organization}/{Subject}";

    /// <summary>
    /// Creates an event of an order aggregate, with the partition key <c>{organization}/sales/order/{aggregateId}</c>.
    /// </summary>
    /// <param name="id">The event ID.</param>
    /// <param name="aggregateId">The aggregate ID, used as the subject.</param>
    /// <param name="organization">The organization.</param>
    /// <returns>The event.</returns>
    public static TestEvent Placed(string id, string aggregateId, string organization = DefaultOrganization) =>
        Create(id, PlacedType, aggregateId, organization);

    /// <summary>
    /// Creates an event of an order aggregate in <see cref="RestartedNamespace"/>, which
    /// <see cref="ImplicitEventConsumerGrain"/> consumes without an explicit subscription.
    /// </summary>
    /// <param name="id">The event ID.</param>
    /// <param name="aggregateId">The aggregate ID, used as the subject.</param>
    /// <returns>The event.</returns>
    public static TestEvent Restarted(string id, string aggregateId) =>
        Create(id, RestartedType, aggregateId, DefaultOrganization);

    private static TestEvent Create(string id, string type, string aggregateId, string organization) =>
        new(
            id,
            type,
            organization,
            aggregateId,
            $"{organization}/sales/order/{aggregateId}",
            $"{{\"orderId\":\"{aggregateId}\",\"eventId\":\"{id}\"}}");
}
