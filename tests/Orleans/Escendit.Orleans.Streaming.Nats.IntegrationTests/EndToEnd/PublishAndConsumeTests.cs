// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using System.Globalization;
using System.Text;
using System.Text.Json;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// End-to-end tests of publishing CloudEvents from a grain through NATS JetStream to a subscribed grain.
/// </summary>
public sealed class PublishAndConsumeTests
{
    private const int Timeout = 60_000;
    private const int DefaultPartitionCount = 32;

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="PublishAndConsumeTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public PublishAndConsumeTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// A grain publishes an event, and a grain subscribed to its stream receives it with every attribute and the
    /// data intact.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task SubscribedGrainReceivesPublishedEvent()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        var published = TestEvent.Placed("evt-0001", "order-1") with { TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" };
        var consumer = await cluster.SubscribeAsync(published.StreamNamespace, published.StreamKey);

        await cluster.Producer.PublishAsync([published]);

        var received = Assert.Single(await cluster.WaitForAsync(consumer, 1, cancellationToken));
        var cloudEvent = received.CloudEvent;
        Assert.Equal(published.Id, cloudEvent.Id);
        Assert.Equal(new Uri(TestCloudEvents.Source), cloudEvent.Source);
        Assert.Equal(published.Type, cloudEvent.Type);
        Assert.Equal(TestCloudEvents.Time, cloudEvent.Time);
        Assert.Equal(TestCloudEvents.DataContentType, cloudEvent.DataContentType);
        Assert.Equal(new Uri(TestCloudEvents.DataSchema), cloudEvent.DataSchema);
        Assert.Equal(published.Subject, cloudEvent.Subject);
        Assert.Equal(published.PartitionKey, cloudEvent["partitionkey"]);
        Assert.Equal(published.Organization, cloudEvent["organization"]);
        Assert.Equal(published.TraceParent, cloudEvent["traceparent"]);
        Assert.Equal(published.Data, JsonSerializer.Serialize(Assert.IsType<JsonElement>(cloudEvent.Data)));
    }

    /// <summary>
    /// The message the provider stores has the subject <c>{prefix}.{partition}.{organization}.{event type}.{subject}</c>,
    /// where the partition is FNV-1a-32 of the partition key modulo the partition count, a <c>ce-</c> header per
    /// attribute (binary content mode), the data as the payload, and the event ID as <c>Nats-Msg-Id</c>.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task StoredMessageHasSubjectCloudEventHeadersAndMessageId()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var published = TestEvent.Placed("evt-0001", "order-1");
        var partition = Fnv1aOracle.Partition(published.PartitionKey, DefaultPartitionCount);

        await cluster.Producer.PublishAsync([published]);

        var message = Assert.Single(await NatsTestStream.ReadAsync(jetStream, cluster.Names, 1, cancellationToken));
        Assert.Equal(
            string.Create(CultureInfo.InvariantCulture, $"{cluster.Names.SubjectPrefix}.{partition}.org-01.sales.order.placed.v1.order-1"),
            message.Subject);
        var headers = Assert.IsType<NATS.Client.Core.NatsHeaders>(message.Headers);
        Assert.Equal("1.0", headers["ce-specversion"]);
        Assert.Equal("evt-0001", headers["ce-id"]);
        Assert.Equal(TestCloudEvents.Source, headers["ce-source"]);
        Assert.Equal(TestEvent.PlacedType, headers["ce-type"]);
        Assert.Equal("2026-01-02T03:04:05Z", headers["ce-time"]);
        Assert.Equal(TestCloudEvents.DataContentType, headers["ce-datacontenttype"]);
        Assert.Equal(TestCloudEvents.DataSchema, headers["ce-dataschema"]);
        Assert.Equal("order-1", headers["ce-subject"]);
        Assert.Equal("org-01/sales/order/order-1", headers["ce-partitionkey"]);
        Assert.Equal("org-01", headers["ce-organization"]);
        Assert.Equal(TestCloudEvents.DataContentType, headers["Content-Type"]);
        Assert.Equal("evt-0001", headers["Nats-Msg-Id"]);
        Assert.Equal(published.Data, Encoding.UTF8.GetString(Assert.IsType<byte[]>(message.Data)));
    }

    /// <summary>
    /// An event published twice with the same ID within the duplicate window is stored once, and delivered once: the
    /// consumer receives the next event right after the first copy.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task EventPublishedTwiceWithSameIdIsStoredOnce()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        await using var connection = _nats.Connect();
        var jetStream = new NatsJSContext(connection);
        var first = TestEvent.Placed("evt-0001", "order-1");
        var fence = TestEvent.Placed("evt-0002", "order-1");
        var consumer = await cluster.SubscribeAsync(first.StreamNamespace, first.StreamKey);

        await cluster.Producer.PublishAsync([first, first]);
        var state = await NatsTestStream.GetStateAsync(jetStream, cluster.Names, cancellationToken);
        await cluster.Producer.PublishAsync([fence]);

        Assert.Equal(1, state.Messages);
        Assert.Equal(1UL, state.LastSeq);
        var received = await cluster.WaitForAsync(consumer, 2, cancellationToken);
        Assert.Equal(["evt-0001", "evt-0002"], received.Select(e => e.CloudEvent.Id));
    }
}
