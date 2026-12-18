// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.EndToEnd;

using System.Diagnostics;
using System.Globalization;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using Xunit;

/// <summary>
/// End-to-end tests of the trace context that travels with an event from the producer to the consumer.
/// </summary>
public sealed class TracingTests
{
    private const int Timeout = 60_000;
    private const int DefaultPartitionCount = 32;
    private const string DestinationTag = "messaging.destination.name";
    private const string TraceId = "0af7651916cd43dd8448eb211c80319c";
    private const string SpanId = "b7ad6b7169203331";

    private readonly NatsContainerFixture _nats;

    /// <summary>
    /// Initializes a new instance of the <see cref="TracingTests"/> class.
    /// </summary>
    /// <param name="nats">The NATS server.</param>
    public TracingTests(NatsContainerFixture nats)
    {
        _nats = nats;
    }

    /// <summary>
    /// The receive span of an event with a <c>traceparent</c> is a child of that <c>traceparent</c>, and the publish
    /// span links to it.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ReceiveSpanParentIsEventTraceParent()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        var published = TestEvent.Placed("evt-0001", "order-1") with { TraceParent = $"00-{TraceId}-{SpanId}-01" };
        using var recorder = ActivityRecorder.ForTag(DestinationTag, Subject(cluster.Names, published));
        var consumer = await cluster.SubscribeAsync(published.StreamNamespace, published.StreamKey);

        await cluster.Producer.PublishAsync([published]);
        await cluster.WaitForAsync(consumer, 1, cancellationToken);

        var publish = Assert.Single(recorder.Stopped, activity => activity.Kind == ActivityKind.Producer);
        var receive = Assert.Single(recorder.Stopped, activity => activity.Kind == ActivityKind.Consumer);
        Assert.Equal(TraceId, receive.TraceId.ToHexString());
        Assert.Equal(SpanId, receive.ParentSpanId.ToHexString());
        var link = Assert.Single(publish.Links);
        Assert.Equal(TraceId, link.Context.TraceId.ToHexString());
        Assert.Equal(SpanId, link.Context.SpanId.ToHexString());
    }

    /// <summary>
    /// The receive span of an event without a <c>traceparent</c> is a child of the publish span, whose trace context
    /// the producer adds to the message.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact(Timeout = Timeout)]
    public async Task ReceiveSpanParentIsPublishSpanWhenEventHasNoTraceParent()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var cluster = await NatsTestCluster.StartAsync(_nats, cancellationToken);
        var published = TestEvent.Placed("evt-0001", "order-1");
        using var recorder = ActivityRecorder.ForTag(DestinationTag, Subject(cluster.Names, published));
        var consumer = await cluster.SubscribeAsync(published.StreamNamespace, published.StreamKey);

        await cluster.Producer.PublishAsync([published]);
        await cluster.WaitForAsync(consumer, 1, cancellationToken);

        var publish = Assert.Single(recorder.Stopped, activity => activity.Kind == ActivityKind.Producer);
        var receive = Assert.Single(recorder.Stopped, activity => activity.Kind == ActivityKind.Consumer);
        Assert.Equal(publish.TraceId, receive.TraceId);
        Assert.Equal(publish.SpanId, receive.ParentSpanId);
    }

    private static string Subject(NatsTestNames names, TestEvent testEvent) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"{names.SubjectPrefix}.{Fnv1aOracle.Partition(testEvent.PartitionKey, DefaultPartitionCount)}.{testEvent.Organization}.{testEvent.StreamNamespace}.{testEvent.Subject}");
}
