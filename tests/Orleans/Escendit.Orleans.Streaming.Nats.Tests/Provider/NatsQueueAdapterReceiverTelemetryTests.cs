// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Diagnostics;
using System.Text.Json;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Streams;
using NATS.Client.Core;
using Xunit;

/// <summary>
/// Tests for the telemetry of <see cref="NatsQueueAdapterReceiver"/>: the receive spans and the redelivered counter.
/// They are apart from <see cref="NatsQueueAdapterReceiverTests"/>, which is at the class-coupling limit.
/// </summary>
/// <remarks>
/// Each test samples only its own trace, or the root spans of its own consumer (<see cref="ActivityRecorder"/>), and
/// its own meters (<see cref="FakeMeterFactory"/>), so tests that run in parallel don't see each other's spans or
/// measurements.
/// </remarks>
public sealed class NatsQueueAdapterReceiverTelemetryTests : IDisposable
{
    private const string ProviderName = "nats";
    private const int Partition = 6;
    private const string Subject = "events.6.org-01.sales.order.placed.v1.order-12345";
    private const string TraceParentHeader = "ce-traceparent";
    private const string TraceState = "congo=t61rcWkgMzE";

    private static readonly TimeSpan InitializeTimeout = TimeSpan.FromSeconds(5);

    private readonly FakeNatsJetStreamConsumerClient _client = new();
    private readonly NatsCloudEventFormatter _formatter = new();
    private readonly FakeLoggerFactory _loggerFactory = new();
    private readonly FakeMeterFactory _meterFactory = new();
    private readonly ActivityTraceId _traceId = ActivityTraceId.CreateRandom();
    private readonly ActivitySpanId _spanId = ActivitySpanId.CreateRandom();

    private FakeNatsPartitionConsumer Consumer => _client.Consumer;

    private string TraceParent => $"00-{_traceId.ToHexString()}-{_spanId.ToHexString()}-01";

    /// <summary>
    /// Disposes the fake logger factory and the fake meter factory.
    /// </summary>
    public void Dispose()
    {
        _loggerFactory.Dispose();
        _meterFactory.Dispose();
    }

    /// <summary>
    /// The receive span of a message continues the trace of the event: its parent is the event's
    /// <c>traceparent</c>, and it carries the event's <c>tracestate</c>.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ReceiveSpanParentIsEventTraceParent()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var recorder = ActivityRecorder.ForTrace(_traceId);
        Consumer.Enqueue(TracedMessage(41));

        await FetchAsync(receiver);

        var span = Assert.Single(recorder.Stopped);
        Assert.Equal(_traceId, span.TraceId);
        Assert.Equal(_spanId, span.ParentSpanId);
        Assert.Equal(TraceState, span.TraceStateString);
    }

    /// <summary>
    /// The receive span is a consumer span with the messaging attributes: the subject as destination, the consumer
    /// as consumer group, and the CloudEvent <c>id</c> as message ID.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ReceiveSpanIsConsumerWithMessagingAttributes()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { ConsumerPrefix = "domain-server" });
        using var recorder = ActivityRecorder.ForTrace(_traceId);
        Consumer.Enqueue(TracedMessage(41, numDelivered: 2));

        await FetchAsync(receiver);

        var span = Assert.Single(recorder.Stopped);
        Assert.Equal("receive", span.DisplayName);
        Assert.Equal(ActivityKind.Consumer, span.Kind);
        Assert.Equal("nats", span.GetTagItem("messaging.system"));
        Assert.Equal("receive", span.GetTagItem("messaging.operation.type"));
        Assert.Equal("receive", span.GetTagItem("messaging.operation.name"));
        Assert.Equal(Subject, span.GetTagItem("messaging.destination.name"));
        Assert.Equal("domain-server-6", span.GetTagItem("messaging.consumer.group.name"));
        Assert.Equal("evt-41", span.GetTagItem("messaging.message.id"));
        Assert.Equal(41L, span.GetTagItem("messaging.nats.stream.sequence"));
        Assert.Equal(2L, span.GetTagItem("messaging.nats.message.delivery_count"));
        Assert.Equal(ActivityStatusCode.Unset, span.Status);
    }

    /// <summary>
    /// A message without a <c>traceparent</c> gets a receive span without a parent.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ReceiveSpanWithoutTraceParentIsRoot()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { ConsumerPrefix = "untraced" });
        using var recorder = ActivityRecorder.ForTag("messaging.consumer.group.name", "untraced-6");
        Consumer.Enqueue(Message(41));

        var containers = await FetchAsync(receiver);

        Assert.Single(containers);
        var span = Assert.Single(recorder.Stopped);
        Assert.Null(span.ParentId);
        Assert.Equal(default, span.ParentSpanId);
    }

    /// <summary>
    /// A message whose <c>ce-traceparent</c> header isn't a valid <c>traceparent</c> gets a receive span without a
    /// parent, and the receiver doesn't throw.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ReceiveSpanWithInvalidTraceParentIsRoot()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { ConsumerPrefix = "invalid-trace" });
        using var recorder = ActivityRecorder.ForTag("messaging.consumer.group.name", "invalid-trace-6");
        var message = Message(41);
        message.Headers![TraceParentHeader] = "00-not-a-trace-parent";
        Consumer.Enqueue(message);

        await FetchAsync(receiver);

        var span = Assert.Single(recorder.Stopped);
        Assert.Null(span.ParentId);
    }

    /// <summary>
    /// A message with a malformed <c>ce-tracestate</c> still gets a receive span in the event's trace, without the
    /// trace state.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ReceiveSpanDropsMalformedTraceState()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var recorder = ActivityRecorder.ForTrace(_traceId);
        Consumer.Enqueue(
            Message(
                41,
                configure: cloudEvent =>
                {
                    cloudEvent[CloudEventAttributes.TraceParent] = TraceParent;
                    cloudEvent[CloudEventAttributes.TraceState] = "Not A=valid tracestate";
                }));

        await FetchAsync(receiver);

        var span = Assert.Single(recorder.Stopped);
        Assert.Equal(_spanId, span.ParentSpanId);
        Assert.Null(span.TraceStateString);
    }

    /// <summary>
    /// A message that can't be decoded still gets a receive span in the event's trace, marked as an error with the
    /// decode failure kind.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UndecodableMessageMarksReceiveSpanAsError()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var recorder = ActivityRecorder.ForTrace(_traceId);
        var headers = new NatsHeaders
        {
            ["Content-Type"] = "application/json",
            [TraceParentHeader] = TraceParent,
        };
        var data = "{\"secret\":\"card-4111\"}"u8.ToArray();
        var expectedKind = _formatter.Decode(headers, data).Failure!.Value.Kind;
        Consumer.Enqueue(new NatsReceivedMessage(Subject, headers, data, 41, 1, new FakeNatsMessageAcknowledger()));

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        var span = Assert.Single(recorder.Stopped);
        Assert.Equal(ActivityStatusCode.Error, span.Status);
        Assert.Null(span.StatusDescription);
        Assert.Equal(expectedKind.ToString(), span.GetTagItem("error.type"));
    }

    /// <summary>
    /// A CloudEvent that can't be mapped to a stream gets a receive span marked as a mapping error.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UnmappableMessageMarksReceiveSpanAsError()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var recorder = ActivityRecorder.ForTrace(_traceId);
        Consumer.Enqueue(TracedMessage(41, type: "com.other.sales.order.placed.v1"));

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        var span = Assert.Single(recorder.Stopped);
        Assert.Equal(ActivityStatusCode.Error, span.Status);
        Assert.Equal("mapping", span.GetTagItem("error.type"));
        Assert.Equal("evt-41", span.GetTagItem("messaging.message.id"));
    }

    /// <summary>
    /// A fetched message that JetStream delivered before is counted as redelivered, with the provider and the
    /// consumer; a first delivery isn't.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RedeliveredMessageIncrementsRedeliveredCounter()
    {
        using var receiver = await CreateInitializedReceiverAsync(new NatsStreamOptions { ConsumerPrefix = "domain-server" });
        using var metrics = new MetricRecorder(_meterFactory);
        Consumer.Enqueue(Message(41, numDelivered: 1), Message(42, numDelivered: 3));

        await FetchAsync(receiver);

        var measurement = Assert.Single(metrics.Get("escendit.streaming.nats.receive.redelivered"));
        Assert.Equal(1, measurement.Value);
        Assert.Equal(ProviderName, measurement.Tags["orleans.stream.provider"]);
        Assert.Equal("domain-server-6", measurement.Tags["messaging.consumer.group.name"]);
    }

    /// <summary>
    /// A redelivered message is counted even if it can't be decoded.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RedeliveredUndecodableMessageIsCounted()
    {
        using var receiver = await CreateInitializedReceiverAsync();
        using var metrics = new MetricRecorder(_meterFactory);
        var headers = new NatsHeaders { ["Content-Type"] = "application/json" };
        Consumer.Enqueue(new NatsReceivedMessage(Subject, headers, "{}"u8.ToArray(), 41, 2, new FakeNatsMessageAcknowledger()));

        var containers = await FetchAsync(receiver);

        Assert.Empty(containers);
        Assert.Single(metrics.Get("escendit.streaming.nats.receive.redelivered"));
    }

    private static CloudEvent CreateEvent(ulong sequence, string type)
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = $"evt-{sequence}",
            Source = new Uri("urn:escendit:sales"),
            Type = type,
            Time = new DateTimeOffset(2026, 12, 18, 10, 15, 30, TimeSpan.Zero),
            DataContentType = "application/json",
            Subject = "order-12345",
            Data = JsonDocument.Parse("{\"orderId\":\"order-12345\"}").RootElement,
        };
        cloudEvent[CloudEventAttributes.PartitionKey] = "org-01/sales/order/order-12345";
        cloudEvent[CloudEventAttributes.Organization] = "org-01";
        return cloudEvent;
    }

    private static Task<IList<IBatchContainer>> FetchAsync(NatsQueueAdapterReceiver receiver) =>
        receiver.GetQueueMessagesAsync(QueueAdapterConstants.UNLIMITED_GET_QUEUE_MSG, TestContext.Current.CancellationToken);

    private NatsReceivedMessage Message(
        ulong sequence,
        ulong numDelivered = 1,
        string type = "com.escendit.sales.order.placed.v1",
        Action<CloudEvent>? configure = null)
    {
        var cloudEvent = CreateEvent(sequence, type);
        configure?.Invoke(cloudEvent);
        var encoded = _formatter.Encode(cloudEvent);
        return new(Subject, encoded.Headers, encoded.Data, sequence, numDelivered, new FakeNatsMessageAcknowledger());
    }

    private NatsReceivedMessage TracedMessage(
        ulong sequence,
        ulong numDelivered = 1,
        string type = "com.escendit.sales.order.placed.v1") =>
        Message(
            sequence,
            numDelivered,
            type,
            cloudEvent =>
            {
                cloudEvent[CloudEventAttributes.TraceParent] = TraceParent;
                cloudEvent[CloudEventAttributes.TraceState] = TraceState;
            });

    private async Task<NatsQueueAdapterReceiver> CreateInitializedReceiverAsync(NatsStreamOptions? options = null)
    {
        options ??= new NatsStreamOptions();
        var receiver = new NatsQueueAdapterReceiver(
            new NatsStreamProviderContext(
                ProviderName,
                options,
                new FakeCloudEventStreamIdMapper(),
                _formatter,
                new FakeTimeProvider(),
                _loggerFactory,
                _meterFactory.CreateMetrics(ProviderName, options.StreamName)),
            Partition,
            _client,
            new FakeNatsJetStreamPublisher());
        try
        {
            await receiver.Initialize(InitializeTimeout, TestContext.Current.CancellationToken);
            return receiver;
        }
        catch
        {
            receiver.Dispose();
            throw;
        }
    }
}
