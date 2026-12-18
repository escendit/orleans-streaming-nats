// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Diagnostics;
using System.Text.Json;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for the telemetry of the publish path of <see cref="NatsQueueAdapter"/>: the publish spans, and the sent and
/// rejected counters. They are apart from <see cref="NatsQueueAdapterTests"/>, which is at the class-coupling limit.
/// </summary>
/// <remarks>
/// Each test samples only its own trace (<see cref="ActivityRecorder"/>) and its own meters
/// (<see cref="FakeMeterFactory"/>), so tests that run in parallel don't see each other's spans or measurements.
/// </remarks>
public sealed class NatsQueueAdapterTelemetryTests : IDisposable
{
    private const string ProviderName = "nats";
    private const string EventId = "evt-0001";
    private const string Organization = "org-01";
    private const string AggregateId = "order-12345";
    private const string PlacedType = "com.escendit.sales.order.placed.v1";
    private const string PlacedNamespace = "sales.order.placed.v1";
    private const string PartitionKey = "org-01/sales/order/order-12345";
    private const string ExpectedSubject = "events.6.org-01.sales.order.placed.v1.order-12345";
    private const string ExistingTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private const string TraceParentHeader = "ce-traceparent";
    private const string DottedOrganization = "acme.corp";

    private static readonly StreamId PlacedStream = StreamId.Create(PlacedNamespace, "org-01/order-12345");
    private static readonly StreamId DottedOrganizationStream =
        StreamId.Create(PlacedNamespace, $"{DottedOrganization}/{AggregateId}");

    private readonly FakeNatsJetStreamPublisher _publisher = new();
    private readonly FakeNatsJetStreamConsumerClient _consumerClient = new();
    private readonly NatsPartitionQueueMapper _queueMapper = new(ProviderName, NatsStreamOptions.DefaultPartitionCount);
    private readonly FakeLoggerFactory _loggerFactory = new();
    private readonly FakeMeterFactory _meterFactory = new();

    /// <summary>
    /// Disposes the fake logger factory and the fake meter factory.
    /// </summary>
    public void Dispose()
    {
        _loggerFactory.Dispose();
        _meterFactory.Dispose();
    }

    /// <summary>
    /// Every published event gets a producer span, a child of the current activity, with the messaging attributes:
    /// the subject as destination and the CloudEvent <c>id</c> as message ID.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task PublishCreatesProducerSpanPerEvent()
    {
        var adapter = CreateAdapter();
        using var parent = ActivityRecorder.StartParent();
        using var recorder = ActivityRecorder.ForTrace(parent.TraceId);

        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(id: "evt-1"), CreateEvent(id: "evt-2")], null, []);

        Assert.Collection(
            recorder.Stopped,
            span => AssertPublishSpan(span, parent, "evt-1", 1),
            span => AssertPublishSpan(span, parent, "evt-2", 2));
    }

    /// <summary>
    /// An event without a <c>traceparent</c> carries the context of its publish span, so the receiver's span is a
    /// child of the publish.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task EventWithoutTraceParentCarriesPublishSpanContext()
    {
        var adapter = CreateAdapter();
        using var parent = ActivityRecorder.StartParent();
        using var recorder = ActivityRecorder.ForTrace(parent.TraceId);

        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []);

        var span = Assert.Single(recorder.Stopped);
        Assert.Equal(span.Id, Assert.Single(Assert.Single(_publisher.Published).Headers[TraceParentHeader]));
    }

    /// <summary>
    /// An event with a <c>traceparent</c> keeps it, and its publish span links to it.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task EventWithTraceParentKeepsItAndIsLinked()
    {
        var adapter = CreateAdapter();
        var cloudEvent = CreateEvent();
        cloudEvent[CloudEventAttributes.TraceParent] = ExistingTraceParent;
        using var parent = ActivityRecorder.StartParent();
        using var recorder = ActivityRecorder.ForTrace(parent.TraceId);

        await adapter.QueueMessageBatchAsync(PlacedStream, [cloudEvent], null, []);

        Assert.Equal(ExistingTraceParent, Assert.Single(Assert.Single(_publisher.Published).Headers[TraceParentHeader]));
        var link = Assert.Single(Assert.Single(recorder.Stopped).Links);
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", link.Context.TraceId.ToHexString());
        Assert.Equal("00f067aa0ba902b7", link.Context.SpanId.ToHexString());
    }

    /// <summary>
    /// An event with a malformed <c>tracestate</c> is linked without it, and the event itself is published
    /// unchanged.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task EventWithMalformedTraceStateIsLinkedWithoutIt()
    {
        var adapter = CreateAdapter();
        var cloudEvent = CreateEvent();
        cloudEvent[CloudEventAttributes.TraceParent] = ExistingTraceParent;
        cloudEvent[CloudEventAttributes.TraceState] = "Not A=valid tracestate";
        using var parent = ActivityRecorder.StartParent();
        using var recorder = ActivityRecorder.ForTrace(parent.TraceId);

        await adapter.QueueMessageBatchAsync(PlacedStream, [cloudEvent], null, []);

        var link = Assert.Single(Assert.Single(recorder.Stopped).Links);
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", link.Context.TraceId.ToHexString());
        Assert.Null(link.Context.TraceState);
        Assert.Equal(
            NatsHeaderValueEncoding.Encode("Not A=valid tracestate"),
            Assert.Single(Assert.Single(_publisher.Published).Headers["ce-tracestate"]));
    }

    /// <summary>
    /// A failed publish marks its span as an error with the exception type, but not the exception message, which
    /// names the event.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FailedPublishMarksSpanAsError()
    {
        var adapter = CreateAdapter();
        _publisher.Exception = new NatsException("can not connect uris: nats://127.0.0.1:4222");
        using var parent = ActivityRecorder.StartParent();
        using var recorder = ActivityRecorder.ForTrace(parent.TraceId);

        await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        var span = Assert.Single(recorder.Stopped);
        Assert.Equal(ActivityStatusCode.Error, span.Status);
        Assert.Null(span.StatusDescription);
        Assert.Equal(typeof(NatsPublishException).FullName, span.GetTagItem("error.type"));
        Assert.Empty(span.Events);
    }

    /// <summary>
    /// A batch that is rejected publishes nothing, and so has no publish span.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RejectedBatchCreatesNoPublishSpan()
    {
        var adapter = CreateAdapter();
        using var parent = ActivityRecorder.StartParent();
        using var recorder = ActivityRecorder.ForTrace(parent.TraceId);

        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, new object[] { CreateEvent(), "not a CloudEvent" }, null, []));

        Assert.Empty(recorder.Stopped);
    }

    /// <summary>
    /// Every published event is counted, with the provider and the stream, and without an error.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task PublishCountsSentMessages()
    {
        var adapter = CreateAdapter();
        using var metrics = new MetricRecorder(_meterFactory);

        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(id: "evt-1"), CreateEvent(id: "evt-2")], null, []);

        var sent = metrics.Get("messaging.client.sent.messages");
        Assert.Equal(2, sent.Count);
        Assert.All(sent, measurement =>
        {
            Assert.Equal(1, measurement.Value);
            Assert.Equal(ProviderName, measurement.Tags["orleans.stream.provider"]);
            Assert.Equal("EVENTS", measurement.Tags["escendit.streaming.nats.stream"]);
            Assert.False(measurement.Tags.ContainsKey("error.type"));
        });
    }

    /// <summary>
    /// A failed publish is counted with its error type.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task FailedPublishIsCountedWithErrorType()
    {
        var adapter = CreateAdapter();
        _publisher.Ack = _ => new("EVENTS", 0, Duplicate: false, ErrorCode: 503, ErrorDescription: "unavailable");
        using var metrics = new MetricRecorder(_meterFactory);

        await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        var measurement = Assert.Single(metrics.Get("messaging.client.sent.messages"));
        Assert.Equal(typeof(NatsPublishException).FullName, measurement.Tags["error.type"]);
    }

    /// <summary>
    /// A rejected event is counted with the reason of the rejection, and isn't counted as sent.
    /// </summary>
    /// <param name="reasonName">The name of the <see cref="PublishRejectionReason"/>.</param>
    /// <param name="expectedTag">The reason tag.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(nameof(PublishRejectionReason.NotACloudEvent), "not_a_cloud_event")]
    [InlineData(nameof(PublishRejectionReason.Envelope), "envelope")]
    [InlineData(nameof(PublishRejectionReason.Organization), "organization")]
    [InlineData(nameof(PublishRejectionReason.Mapping), "mapping")]
    [InlineData(nameof(PublishRejectionReason.Subject), "subject")]
    public async Task RejectionIncrementsRejectedCounterWithReason(string reasonName, string expectedTag)
    {
        var (adapter, streamId, item) = CreateRejection(Enum.Parse<PublishRejectionReason>(reasonName));
        using var metrics = new MetricRecorder(_meterFactory);

        await Assert.ThrowsAnyAsync<Exception>(() => adapter.QueueMessageBatchAsync(streamId, new[] { item }, null, []));

        var measurement = Assert.Single(metrics.Get("escendit.streaming.nats.publish.rejected"));
        Assert.Equal(1, measurement.Value);
        Assert.Equal(ProviderName, measurement.Tags["orleans.stream.provider"]);
        Assert.Equal(expectedTag, measurement.Tags["escendit.streaming.nats.reason"]);
        Assert.Empty(metrics.Get("messaging.client.sent.messages"));
    }

    /// <summary>
    /// The receive span of a published event is a child of its publish span: the trace context, its
    /// <c>tracestate</c> included, survives the headers the adapter writes and the receiver reads.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ReceiveSpanOfPublishedEventIsChildOfPublishSpan()
    {
        var adapter = CreateAdapter();
        using var parent = ActivityRecorder.StartParent();
        parent.TraceStateString = "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7";
        using var recorder = ActivityRecorder.ForTrace(parent.TraceId);
        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []);
        var published = Assert.Single(_publisher.Published);
        using var receiver = (NatsQueueAdapterReceiver)adapter.CreateReceiver(_queueMapper.GetQueueForStream(PlacedStream));
        await receiver.Initialize(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        _consumerClient.Consumer.Enqueue(
            new NatsReceivedMessage(
                published.Subject,
                published.Headers,
                published.Data,
                StreamSequence: 1,
                NumDelivered: 1,
                new FakeNatsMessageAcknowledger()));

        await receiver.GetQueueMessagesAsync(
            QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG,
            TestContext.Current.CancellationToken);

        var spans = recorder.Stopped;
        Assert.Equal(["publish", "receive"], spans.Select(span => span.DisplayName));
        var (publish, receive) = (spans[0], spans[1]);
        Assert.Equal(publish.TraceId, receive.TraceId);
        Assert.Equal(publish.SpanId, receive.ParentSpanId);
        Assert.Equal(parent.TraceStateString, receive.TraceStateString);
    }

    private static CloudEvent CreateEvent(
        string id = EventId,
        string type = PlacedType,
        string organization = Organization,
        string partitionKey = PartitionKey)
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = id,
            Source = new Uri("urn:escendit:sales"),
            Type = type,
            Time = new DateTimeOffset(2026, 12, 18, 10, 15, 30, TimeSpan.Zero),
            DataContentType = "application/json",
            DataSchema = new Uri("https://schemas.escendit.com/sales/order-placed/v1.json"),
            Subject = AggregateId,
            Data = JsonDocument.Parse("{\"orderId\":\"order-12345\"}").RootElement,
        };
        cloudEvent[CloudEventAttributes.PartitionKey] = partitionKey;
        cloudEvent[CloudEventAttributes.Organization] = organization;
        return cloudEvent;
    }

    private static CloudEvent CreateDottedOrganizationEvent() =>
        CreateEvent(organization: DottedOrganization, partitionKey: $"{DottedOrganization}/sales/order/{AggregateId}");

    private static void AssertPublishSpan(Activity span, Activity parent, string eventId, long sequence)
    {
        Assert.Equal("publish", span.DisplayName);
        Assert.Equal(ActivityKind.Producer, span.Kind);
        Assert.Equal(parent.SpanId, span.ParentSpanId);
        Assert.Equal("nats", span.GetTagItem("messaging.system"));
        Assert.Equal("send", span.GetTagItem("messaging.operation.type"));
        Assert.Equal("publish", span.GetTagItem("messaging.operation.name"));
        Assert.Equal(ExpectedSubject, span.GetTagItem("messaging.destination.name"));
        Assert.Equal(eventId, span.GetTagItem("messaging.message.id"));
        Assert.Equal("EVENTS", span.GetTagItem("messaging.nats.stream"));
        Assert.Equal(sequence, span.GetTagItem("messaging.nats.stream.sequence"));
        Assert.Equal(ActivityStatusCode.Unset, span.Status);
    }

    private (NatsQueueAdapter Adapter, StreamId StreamId, object Item) CreateRejection(PublishRejectionReason reason)
    {
        switch (reason)
        {
            case PublishRejectionReason.NotACloudEvent:
                return (CreateAdapter(), PlacedStream, 42);
            case PublishRejectionReason.Envelope:
                var invalid = CreateEvent();
                invalid[CloudEventAttributes.PartitionKey] = null;
                return (CreateAdapter(), PlacedStream, invalid);
            case PublishRejectionReason.Organization:
                return (CreateAdapter(), PlacedStream, CreateEvent(organization: "org-02", partitionKey: "org-02/sales/order/order-12345"));
            case PublishRejectionReason.Mapping:
                return (CreateAdapter(), PlacedStream, CreateEvent(type: "com.escendit.sales.order.paid.v1"));
            case PublishRejectionReason.Subject:
                return (
                    CreateAdapter(streamIdMapper: new FixedStreamIdMapper(DottedOrganizationStream)),
                    DottedOrganizationStream,
                    CreateDottedOrganizationEvent());
            default:
                throw new ArgumentOutOfRangeException(nameof(reason), reason, "No rejection for the reason.");
        }
    }

    private NatsQueueAdapter CreateAdapter(ICloudEventStreamIdMapper? streamIdMapper = null)
    {
        var options = new NatsStreamOptions();
        var context = new NatsStreamProviderContext(
            ProviderName,
            options,
            streamIdMapper ?? new DefaultCloudEventStreamIdMapper(),
            new NatsCloudEventFormatter(),
            new FakeTimeProvider(),
            _loggerFactory,
            _meterFactory.CreateMetrics(ProviderName, options.StreamName));
        return new(
            context,
            _publisher,
            new NatsQueueAdapterReceiverFactory(context, _queueMapper, _consumerClient, _publisher),
            TestContext.Current.CancellationToken);
    }

    /// <summary>
    /// A custom mapper that maps every CloudEvent to one stream, without checking its attributes.
    /// </summary>
    /// <param name="streamId">The stream every CloudEvent maps to.</param>
    private sealed class FixedStreamIdMapper(StreamId streamId) : ICloudEventStreamIdMapper
    {
        /// <inheritdoc />
        public StreamId GetStreamId(CloudEvent cloudEvent) => streamId;
    }
}
