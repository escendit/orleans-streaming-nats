// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.Extensions;

/// <summary>
/// Builds CloudEvents with every attribute the provider requires.
/// </summary>
internal static class TestCloudEvents
{
    /// <summary>
    /// The <c>source</c> of every test event.
    /// </summary>
    public const string Source = "urn:escendit:integration-tests";

    /// <summary>
    /// The <c>dataschema</c> of every test event.
    /// </summary>
    public const string DataSchema = "https://schemas.escendit.com/tests/order/v1";

    /// <summary>
    /// The <c>datacontenttype</c> of every test event.
    /// </summary>
    public const string DataContentType = "application/json";

    /// <summary>
    /// The <c>time</c> of every test event: fixed, so no test depends on the clock.
    /// </summary>
    public static readonly DateTimeOffset Time = new(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);

    /// <summary>
    /// Gets the extension attributes of the test events.
    /// </summary>
    /// <value>The extension attributes.</value>
    public static IReadOnlyList<CloudEventAttribute> Extensions { get; } =
    [
        Partitioning.PartitionKeyAttribute,
        CloudEventAttribute.CreateExtension("organization", CloudEventAttributeType.String),
        CloudEventAttribute.CreateExtension("traceparent", CloudEventAttributeType.String),
    ];

    /// <summary>
    /// Builds the CloudEvent of a test event.
    /// </summary>
    /// <param name="testEvent">The test event.</param>
    /// <returns>The CloudEvent.</returns>
    public static CloudEvent Create(TestEvent testEvent)
    {
        ArgumentNullException.ThrowIfNull(testEvent);

        using var data = JsonDocument.Parse(testEvent.Data);
        var cloudEvent = new CloudEvent(CloudEventsSpecVersion.V1_0, Extensions)
        {
            Id = testEvent.Id,
            Source = new Uri(Source),
            Type = testEvent.Type,
            Time = Time,
            DataContentType = DataContentType,
            DataSchema = new Uri(DataSchema),
            Subject = testEvent.Subject,
            Data = data.RootElement.Clone(),
            ["partitionkey"] = testEvent.PartitionKey,
            ["organization"] = testEvent.Organization,
        };
        if (testEvent.TraceParent is { } traceParent)
        {
            cloudEvent["traceparent"] = traceParent;
        }

        return cloudEvent;
    }
}
