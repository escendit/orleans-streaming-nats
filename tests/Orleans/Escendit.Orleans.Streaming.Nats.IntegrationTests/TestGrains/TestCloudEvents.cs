// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using System.Text;
using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.Extensions;
using NATS.Client.Core;

/// <summary>
/// Builds CloudEvents with every attribute the provider requires, as CloudEvent objects for the producer grain, or as
/// NATS messages in binary content mode for tests that publish to JetStream directly, like a publisher outside
/// Orleans.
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

    /// <summary>
    /// Builds the headers of a test event in binary content mode: the attributes in <c>ce-</c> headers, the content
    /// type, and the ID as <c>Nats-Msg-Id</c>.
    /// </summary>
    /// <param name="testEvent">The test event.</param>
    /// <returns>The headers.</returns>
    public static NatsHeaders CreateBinaryModeHeaders(TestEvent testEvent)
    {
        ArgumentNullException.ThrowIfNull(testEvent);

        return new NatsHeaders
        {
            ["ce-specversion"] = "1.0",
            ["ce-id"] = testEvent.Id,
            ["ce-source"] = Source,
            ["ce-type"] = testEvent.Type,
            ["ce-time"] = "2026-01-02T03:04:05Z",
            ["ce-dataschema"] = DataSchema,
            ["ce-subject"] = testEvent.Subject,
            ["ce-partitionkey"] = testEvent.PartitionKey,
            ["ce-organization"] = testEvent.Organization,
            ["Content-Type"] = DataContentType,
            ["Nats-Msg-Id"] = testEvent.Id,
        };
    }

    /// <summary>
    /// Builds the body of a test event in binary content mode: its JSON data.
    /// </summary>
    /// <param name="testEvent">The test event.</param>
    /// <returns>The body.</returns>
    public static byte[] CreateBinaryModeBody(TestEvent testEvent)
    {
        ArgumentNullException.ThrowIfNull(testEvent);

        return Encoding.UTF8.GetBytes(testEvent.Data);
    }
}
