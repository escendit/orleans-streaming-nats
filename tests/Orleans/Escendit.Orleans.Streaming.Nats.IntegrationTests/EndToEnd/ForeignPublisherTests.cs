// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using System.Globalization;
using System.Text;
using System.Text.Json;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// End-to-end tests of CloudEvents that a publisher outside Orleans writes to JetStream with the plain NATS client,
/// following the CloudEvents NATS protocol binding rather than the provider's formatter.
/// </summary>
public sealed class ForeignPublisherTests
{
    private const int Timeout = 60_000;
    private const int DefaultPartitionCount = 32;
    private const string Data = "{\"orderId\":\"order-1\",\"total\":42.5}";

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="ForeignPublisherTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public ForeignPublisherTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// A CloudEvent published in binary content mode (attributes in <c>ce-</c> headers, data as the payload) reaches
    /// the subscribed grain.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ConsumerReceivesEventPublishedInBinaryMode()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var expected = TestEvent.Placed("evt-foreign-binary", "order-1");
        var consumer = await cluster.SubscribeAsync(expected.StreamNamespace, expected.StreamKey);
        var headers = new NatsHeaders
        {
            ["ce-specversion"] = "1.0",
            ["ce-id"] = expected.Id,
            ["ce-source"] = TestCloudEvents.Source,
            ["ce-type"] = expected.Type,
            ["ce-time"] = "2026-01-02T03:04:05Z",
            ["ce-dataschema"] = TestCloudEvents.DataSchema,
            ["ce-subject"] = expected.Subject,
            ["ce-partitionkey"] = expected.PartitionKey,
            ["ce-organization"] = expected.Organization,
            ["Content-Type"] = TestCloudEvents.DataContentType,
            ["Nats-Msg-Id"] = expected.Id,
        };

        var ack = await jetStream.PublishAsync(
            Subject(cluster.Names, expected),
            Encoding.UTF8.GetBytes(Data),
            headers: headers,
            cancellationToken: cancellationToken);

        ack.EnsureSuccess();
        var received = Assert.Single(await cluster.WaitForAsync(consumer, 1, cancellationToken)).CloudEvent;
        Assert.Equal(expected.Id, received.Id);
        Assert.Equal(expected.Type, received.Type);
        Assert.Equal(TestCloudEvents.Time, received.Time);
        Assert.Equal(TestCloudEvents.DataContentType, received.DataContentType);
        Assert.Equal(expected.Subject, received.Subject);
        Assert.Equal(expected.PartitionKey, received["partitionkey"]);
        Assert.Equal(expected.Organization, received["organization"]);
        Assert.Equal(Data, JsonSerializer.Serialize(Assert.IsType<JsonElement>(received.Data)));
    }

    /// <summary>
    /// A CloudEvent published in structured content mode (the whole event as <c>application/cloudevents+json</c>)
    /// reaches the subscribed grain.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ConsumerReceivesEventPublishedInStructuredMode()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var expected = TestEvent.Placed("evt-foreign-structured", "order-1");
        var consumer = await cluster.SubscribeAsync(expected.StreamNamespace, expected.StreamKey);
        var body = $$"""
            {
              "specversion": "1.0",
              "id": "{{expected.Id}}",
              "source": "{{TestCloudEvents.Source}}",
              "type": "{{expected.Type}}",
              "time": "2026-01-02T03:04:05Z",
              "datacontenttype": "{{TestCloudEvents.DataContentType}}",
              "dataschema": "{{TestCloudEvents.DataSchema}}",
              "subject": "{{expected.Subject}}",
              "partitionkey": "{{expected.PartitionKey}}",
              "organization": "{{expected.Organization}}",
              "data": {{Data}}
            }
            """;
        var headers = new NatsHeaders
        {
            ["Content-Type"] = "application/cloudevents+json; charset=utf-8",
            ["Nats-Msg-Id"] = expected.Id,
        };

        var ack = await jetStream.PublishAsync(
            Subject(cluster.Names, expected),
            Encoding.UTF8.GetBytes(body),
            headers: headers,
            cancellationToken: cancellationToken);

        ack.EnsureSuccess();
        var received = Assert.Single(await cluster.WaitForAsync(consumer, 1, cancellationToken)).CloudEvent;
        Assert.Equal(expected.Id, received.Id);
        Assert.Equal(expected.Type, received.Type);
        Assert.Equal(TestCloudEvents.Time, received.Time);
        Assert.Equal(expected.Subject, received.Subject);
        Assert.Equal(expected.PartitionKey, received["partitionkey"]);
        Assert.Equal(expected.Organization, received["organization"]);
        Assert.Equal(Data, JsonSerializer.Serialize(Assert.IsType<JsonElement>(received.Data)));
    }

    private static string Subject(NatsTestNames names, TestEvent testEvent) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"{names.SubjectPrefix}.{Fnv1aOracle.Partition(testEvent.PartitionKey, DefaultPartitionCount)}.{testEvent.Organization}.{testEvent.StreamNamespace}.{testEvent.Subject}");
}
