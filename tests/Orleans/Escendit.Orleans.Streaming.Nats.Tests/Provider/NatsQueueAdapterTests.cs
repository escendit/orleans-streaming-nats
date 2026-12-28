// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Diagnostics;
using System.Text.Json;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Providers.Streams.Common;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Xunit;

/// <summary>
/// Tests for the publish path of <see cref="NatsQueueAdapter"/>.
/// </summary>
public sealed class NatsQueueAdapterTests : IDisposable
{
    private const string ProviderName = "nats";
    private const string EventId = "evt-0001";
    private const string Organization = "org-01";
    private const string AggregateId = "order-12345";
    private const string PlacedType = "com.escendit.sales.order.placed.v1";
    private const string PlacedNamespace = "sales.order.placed.v1";
    private const string PartitionKey = "org-01/sales/order/order-12345";
    private const string ExpectedSubject = "events.6.org-01.sales.order.placed.v1.order-12345";
    private const string Data = "{\"orderId\":\"order-12345\",\"total\":42.5}";
    private const string ParentTraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    private const string ExistingTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private const string TraceParentHeader = "ce-traceparent";
    private const string TraceStateHeader = "ce-tracestate";
    private const string MessageIdHeader = "Nats-Msg-Id";
    private const string DottedOrganization = "acme.corp";

    private static readonly StreamId PlacedStream = StreamId.Create(PlacedNamespace, "org-01/order-12345");
    private static readonly StreamId DottedOrganizationStream =
        StreamId.Create(PlacedNamespace, $"{DottedOrganization}/{AggregateId}");

    private readonly FakeNatsJetStreamPublisher _publisher = new();
    private readonly FakeLogger<NatsQueueAdapter> _logger = new();
    private readonly FakeLogger<NatsQueueAdapterReceiver> _receiverLogger = new();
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
    /// A batch with an item that isn't a CloudEvent is rejected as a whole: not even the valid item before it is
    /// published.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task NonCloudEventItemThrowsAndPublishesNothing()
    {
        var adapter = CreateAdapter();
        object[] batch = [CreateEvent(), "not a CloudEvent"];

        await Assert.ThrowsAsync<ArgumentException>(() => adapter.QueueMessageBatchAsync(PlacedStream, batch, null, []));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// A batch with an event whose envelope is invalid is rejected as a whole, and the message names the attribute.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InvalidEnvelopeThrowsAndPublishesNothing()
    {
        var adapter = CreateAdapter();
        var invalid = CreateEvent(id: "evt-0002");
        invalid[CloudEventAttributes.PartitionKey] = null;

        var exception = await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(), invalid], null, []));

        Assert.Contains(CloudEventAttributes.PartitionKey, exception.Message, StringComparison.Ordinal);
        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// An event of another organization than the stream's is rejected, and nothing is published.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task OrganizationMismatchThrowsAndPublishesNothing()
    {
        var adapter = CreateAdapter();
        var otherOrganization = CreateEvent(organization: "org-02", partitionKey: "org-02/sales/order/order-12345");

        await Assert.ThrowsAsync<OrganizationMismatchException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(), otherOrganization], null, []));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// An <c>order.paid</c> event sent to the <c>sales.order.placed.v1</c> stream is rejected, and nothing is
    /// published. The message names both namespaces, but not the stream key.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MappingMismatchThrowsAndPublishesNothing()
    {
        var adapter = CreateAdapter();
        var paid = CreateEvent(type: "com.escendit.sales.order.paid.v1");

        var exception = await Assert.ThrowsAsync<StreamMappingMismatchException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(), paid], null, []));

        Assert.Contains(PlacedNamespace, exception.Message, StringComparison.Ordinal);
        Assert.Contains("sales.order.paid.v1", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(AggregateId, exception.Message, StringComparison.Ordinal);
        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// An event the stream ID mapper can't map, such as one with another type prefix, is rejected, and nothing is
    /// published.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task UnmappableEventThrowsAndPublishesNothing()
    {
        var adapter = CreateAdapter();
        var otherPrefix = CreateEvent(type: "com.other.sales.order.placed.v1");

        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(), otherPrefix], null, []));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// An event that passes the organization and mapping checks but can't be turned into a NATS subject, such as one
    /// whose organization contains a <c>.</c> and that a custom mapper accepts, is rejected, and nothing is published.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InvalidSubjectTokenThrowsAndPublishesNothing()
    {
        var adapter = CreateAdapter(streamIdMapper: new FixedStreamIdMapper(DottedOrganizationStream));

        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(DottedOrganizationStream, [CreateDottedOrganizationEvent()], null, []));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// An event that can't be turned into a NATS subject is logged with the reason
    /// <see cref="PublishRejectionReason.Subject"/>.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task InvalidSubjectTokenIsLogged()
    {
        var adapter = CreateAdapter(streamIdMapper: new FixedStreamIdMapper(DottedOrganizationStream));

        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(DottedOrganizationStream, [CreateDottedOrganizationEvent()], null, []));

        var entry = Assert.Single(_logger.Entries);
        Assert.Equal(PublishRejectionReason.Subject, entry.Properties["Reason"]);
        Assert.Equal(EventId, entry.Properties["CloudEventId"]);
        Assert.DoesNotContain(DottedOrganization, entry.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The event is published to its subject, in binary mode, with its <c>id</c> as <c>Nats-Msg-Id</c>.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task PublishedMessageHasSubjectHeadersAndMessageId()
    {
        var adapter = CreateAdapter();
        var cloudEvent = CreateEvent();
        var expected = new NatsCloudEventFormatter().Encode(CreateEvent());

        await adapter.QueueMessageBatchAsync(PlacedStream, [cloudEvent], null, []);

        var published = Assert.Single(_publisher.Published);
        Assert.Equal(ExpectedSubject, published.Subject);
        Assert.Equal(EventId, Assert.Single(published.Headers[MessageIdHeader]));
        Assert.Equal(PlacedType, Assert.Single(published.Headers["ce-type"]));
        Assert.Equal(Organization, Assert.Single(published.Headers["ce-organization"]));
        Assert.Equal(PartitionKey, Assert.Single(published.Headers["ce-partitionkey"]));
        Assert.Equal("application/json", Assert.Single(published.Headers["Content-Type"]));
        Assert.Equal(expected.Data.ToArray(), published.Data);
    }

    /// <summary>
    /// The subject follows the subject prefix, partition count, and type prefix of the options.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task SubjectFollowsOptions()
    {
        var options = new NatsStreamOptions { SubjectPrefix = "prod.events", PartitionCount = 1, TypePrefix = "io.acme." };
        var adapter = CreateAdapter(options, new DefaultCloudEventStreamIdMapper("io.acme."));

        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(type: "io.acme.sales.order.placed.v1")], null, []);

        Assert.Equal(
            "prod.events.0.org-01.sales.order.placed.v1.order-12345",
            Assert.Single(_publisher.Published).Subject);
    }

    /// <summary>
    /// A batch is published in order.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task BatchIsPublishedInOrder()
    {
        var adapter = CreateAdapter();

        await adapter.QueueMessageBatchAsync(
            PlacedStream,
            [CreateEvent(id: "evt-1"), CreateEvent(id: "evt-2"), CreateEvent(id: "evt-3")],
            null,
            []);

        Assert.Equal(
            ["evt-1", "evt-2", "evt-3"],
            _publisher.Published.Select(message => message.Headers[MessageIdHeader].ToString()));
    }

    /// <summary>
    /// An empty batch publishes nothing.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task EmptyBatchPublishesNothing()
    {
        var adapter = CreateAdapter();

        await adapter.QueueMessageBatchAsync(PlacedStream, Array.Empty<CloudEvent>(), null, []);

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// A duplicate acknowledgement means JetStream already has the event, so the publish succeeds.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task DuplicateAckIsSuccess()
    {
        var adapter = CreateAdapter();
        _publisher.Ack = _ => new("EVENTS", 42, Duplicate: true);

        var exception = await Record.ExceptionAsync(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        Assert.Null(exception);
        Assert.Single(_publisher.Published);
    }

    /// <summary>
    /// An acknowledgement with an error throws, so the producer sees the failure and can retry; the rest of the
    /// batch isn't published.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ErrorAckThrowsNatsPublishException()
    {
        var adapter = CreateAdapter();
        _publisher.Ack = _ => new(null, 0, Duplicate: false, ErrorCode: 503, ErrorDescription: "storage unavailable");

        var exception = await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(id: "evt-1"), CreateEvent(id: "evt-2")], null, []));

        Assert.Contains("503", exception.Message, StringComparison.Ordinal);
        Assert.Contains("storage unavailable", exception.Message, StringComparison.Ordinal);
        Assert.Single(_publisher.Published);
    }

    /// <summary>
    /// An acknowledgement from another stream than the configured one throws: another stream captured the subject.
    /// </summary>
    /// <param name="stream">The stream in the acknowledgement.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData("OTHER")]
    [InlineData("events")]
    [InlineData(null)]
    public async Task AckFromOtherStreamThrowsNatsPublishException(string? stream)
    {
        var adapter = CreateAdapter();
        _publisher.Ack = _ => new(stream, 1, Duplicate: false);

        await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));
    }

    /// <summary>
    /// A failure of the NATS client, such as no connection or no responders, reaches the producer as a
    /// <see cref="NatsPublishException"/> that names the event and keeps the failure as its inner exception, so a
    /// producer catches one type for every publish failure.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task NatsClientFailureThrowsNatsPublishException()
    {
        var adapter = CreateAdapter();
        var failure = new NatsException("can not connect uris: nats://127.0.0.1:4222");
        _publisher.Exception = failure;

        var exception = await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(id: "evt-1")], null, []));

        Assert.Same(failure, exception.InnerException);
        Assert.Contains("evt-1", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The message of a wrapped failure doesn't repeat the client's message, which can hold a server URL with
    /// credentials; the client's message stays on the inner exception.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task WrappedFailureDoesNotRepeatTheClientMessage()
    {
        var adapter = CreateAdapter();
        _publisher.Exception = new NatsException("can not connect uris: nats://user:placeholder@127.0.0.1:4222");

        var exception = await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        Assert.DoesNotContain("placeholder", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A JetStream failure of the NATS client is wrapped too: <see cref="NatsJSException"/> is a
    /// <see cref="NatsException"/>.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task JetStreamClientFailureThrowsNatsPublishException()
    {
        var adapter = CreateAdapter();
        var failure = new NatsJSException("no response from stream");
        _publisher.Exception = failure;

        var exception = await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        Assert.Same(failure, exception.InnerException);
    }

    /// <summary>
    /// When the NATS client fails in the middle of a batch, the events before are published and the rest isn't.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task NatsClientFailureStopsTheBatch()
    {
        var adapter = CreateAdapter();
        _publisher.Ack = index => index == 1
            ? throw new NatsException("connection lost")
            : new("EVENTS", (ulong)index + 1, Duplicate: false);

        var exception = await Assert.ThrowsAsync<NatsPublishException>(
            () => adapter.QueueMessageBatchAsync(
                PlacedStream,
                [CreateEvent(id: "evt-1"), CreateEvent(id: "evt-2"), CreateEvent(id: "evt-3")],
                null,
                []));

        Assert.Contains("evt-2", exception.Message, StringComparison.Ordinal);
        Assert.Equal(2, _publisher.Published.Count);
    }

    /// <summary>
    /// A cancelled publish stays a cancellation: it isn't a publish failure.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task PublisherCancellationPropagatesUnchanged()
    {
        var adapter = CreateAdapter();
        var cancellation = new OperationCanceledException();
        _publisher.Exception = cancellation;

        var exception = await Assert.ThrowsAsync<OperationCanceledException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        Assert.Same(cancellation, exception);
    }

    /// <summary>
    /// An exception that doesn't come from the NATS client, such as a bug, reaches the producer unchanged.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task NonNatsPublisherExceptionPropagatesUnchanged()
    {
        var adapter = CreateAdapter();
        var failure = new InvalidOperationException("unexpected");
        _publisher.Exception = failure;

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        Assert.Same(failure, exception);
    }

    /// <summary>
    /// An event without <c>traceparent</c> gets the trace context of the current activity.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MissingTraceParentIsSetFromCurrentActivity()
    {
        var adapter = CreateAdapter();
        using var activity = StartActivity();
        activity.TraceStateString = "congo=t61rcWkgMzE";

        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []);

        var headers = Assert.Single(_publisher.Published).Headers;
        Assert.Equal(activity.Id, Assert.Single(headers[TraceParentHeader]));
        Assert.Equal("congo=t61rcWkgMzE", Assert.Single(headers[TraceStateHeader]));
    }

    /// <summary>
    /// An event with a <c>traceparent</c> keeps it, even with a current activity.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ExistingTraceParentIsKept()
    {
        var adapter = CreateAdapter();
        var cloudEvent = CreateEvent();
        cloudEvent[CloudEventAttributes.TraceParent] = ExistingTraceParent;
        using var activity = StartActivity();

        await adapter.QueueMessageBatchAsync(PlacedStream, [cloudEvent], null, []);

        Assert.Equal(ExistingTraceParent, Assert.Single(Assert.Single(_publisher.Published).Headers[TraceParentHeader]));
    }

    /// <summary>
    /// Without a <c>traceparent</c> and without a current activity, the event is published without trace context.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task MissingTraceParentWithoutActivityPublishesWithoutIt()
    {
        var adapter = CreateAdapter();
        Activity.Current = null;

        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []);

        Assert.False(Assert.Single(_publisher.Published).Headers.ContainsKey(TraceParentHeader));
    }

    /// <summary>
    /// Setting the trace context doesn't change the producer's CloudEvent.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CallerCloudEventIsNotModified()
    {
        var adapter = CreateAdapter();
        var cloudEvent = CreateEvent();
        using var activity = StartActivity();

        await adapter.QueueMessageBatchAsync(PlacedStream, [cloudEvent], null, []);

        Assert.Null(cloudEvent[CloudEventAttributes.TraceParent]);
        Assert.Null(cloudEvent[CloudEventAttributes.TraceState]);
    }

    /// <summary>
    /// The adapter's lifetime token is passed to every publish.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task LifetimeTokenIsPassedToPublisher()
    {
        using var lifetime = new CancellationTokenSource();
        var adapter = CreateAdapter(lifetimeToken: lifetime.Token);

        await adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(id: "evt-1"), CreateEvent(id: "evt-2")], null, []);

        Assert.Equal(2, _publisher.Published.Count);
        Assert.All(_publisher.Published, message => Assert.Equal(lifetime.Token, message.CancellationToken));
    }

    /// <summary>
    /// Once the adapter's lifetime is over, a batch is refused before anything is published: the NATS client would
    /// otherwise still send the message, and report the cancellation only afterwards.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CancelledLifetimeTokenThrowsAndPublishesNothing()
    {
        var adapter = CreateAdapter(lifetimeToken: new CancellationToken(canceled: true));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], null, []));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// The publish side isn't rewindable: a sequence token is rejected, and nothing is published.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task NonNullSequenceTokenThrows()
    {
        var adapter = CreateAdapter();

        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent()], new EventSequenceTokenV2(1), []));

        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// A rejection is logged as a warning with the reason, the event <c>id</c>, and the stream namespace, but without
    /// the organizations, the aggregate ID, or the data.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RejectionIsLoggedWithoutPayload()
    {
        var adapter = CreateAdapter();
        var otherOrganization = CreateEvent(organization: "org-02", partitionKey: "org-02/sales/order/order-12345");

        await Assert.ThrowsAsync<OrganizationMismatchException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [otherOrganization], null, []));

        var entry = Assert.Single(_logger.Entries);
        Assert.Equal(LogLevel.Warning, entry.Level);
        Assert.Equal(PublishRejectionReason.Organization, entry.Properties["Reason"]);
        Assert.Equal(EventId, entry.Properties["CloudEventId"]);
        Assert.Equal(PlacedNamespace, entry.Properties["StreamNamespace"]);
        Assert.Null(entry.Exception);
        Assert.DoesNotContain("org-01", entry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("org-02", entry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(AggregateId, entry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("orderId", entry.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Each kind of rejection is logged with its reason.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task RejectionReasonsAreLogged()
    {
        var adapter = CreateAdapter();
        var invalid = CreateEvent();
        invalid[CloudEventAttributes.PartitionKey] = null;

        await Assert.ThrowsAsync<ArgumentException>(() => adapter.QueueMessageBatchAsync(PlacedStream, [42], null, []));
        await Assert.ThrowsAsync<ArgumentException>(() => adapter.QueueMessageBatchAsync(PlacedStream, [invalid], null, []));
        await Assert.ThrowsAsync<StreamMappingMismatchException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(type: "com.escendit.sales.order.paid.v1")], null, []));
        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [CreateEvent(type: "com.other.sales.order.placed.v1")], null, []));

        Assert.Equal(
            [
                PublishRejectionReason.NotACloudEvent,
                PublishRejectionReason.Envelope,
                PublishRejectionReason.Mapping,
                PublishRejectionReason.Mapping,
            ],
            _logger.Entries.Select(entry => (PublishRejectionReason)entry.Properties["Reason"]!));
    }

    /// <summary>
    /// The adapter is named after the provider, writes and reads, and isn't rewindable.
    /// </summary>
    [Fact]
    public void AdapterDescribesProvider()
    {
        var adapter = CreateAdapter();

        Assert.Equal(ProviderName, adapter.Name);
        Assert.Equal(StreamProviderDirection.ReadWrite, adapter.Direction);
        Assert.False(adapter.IsRewindable);
    }

    /// <summary>
    /// The receiver of a queue consumes the partition of the queue, with the consumer client of the adapter.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task CreateReceiverReturnsReceiverForQueuePartition()
    {
        var adapter = CreateAdapter(new NatsStreamOptions { ConsumerPrefix = "domain-server" });
        var queue = _queueMapper.GetAllQueues().ElementAt(6);

        using var receiver = Assert.IsType<NatsQueueAdapterReceiver>(adapter.CreateReceiver(queue));
        await receiver.Initialize(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        var created = Assert.Single(_consumerClient.Created);
        Assert.Equal("domain-server-6", created.Config.Name);
        Assert.Equal("events.6.>", created.Config.FilterSubject);
    }

    /// <summary>
    /// An event that the publish path's envelope validator, <see cref="CloudEventEnvelopeValidator"/> with
    /// <c>traceparent</c> optional, rejects is rejected by the adapter with the reason
    /// <see cref="PublishRejectionReason.Envelope"/>, and nothing is published. A publisher that checks its events with
    /// that validator first finds the same events.
    /// </summary>
    /// <param name="kindName">The name of the <see cref="CloudEventViolationKind"/> of the event's violation.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(nameof(CloudEventViolationKind.Missing))]
    [InlineData(nameof(CloudEventViolationKind.Empty))]
    [InlineData(nameof(CloudEventViolationKind.WrongType))]
    [InlineData(nameof(CloudEventViolationKind.InvalidFormat))]
    public async Task EventTheEnvelopeValidatorRejectsIsRejectedAsEnvelope(string kindName)
    {
        var adapter = CreateAdapter();
        var cloudEvent = CreateEventWith(Enum.Parse<CloudEventViolationKind>(kindName));
        var validation = new CloudEventEnvelopeValidator(requireTraceParent: false).Validate(cloudEvent);

        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(PlacedStream, [cloudEvent], null, []));

        Assert.False(validation.IsValid);
        var entry = Assert.Single(_logger.Entries);
        Assert.Equal(PublishRejectionReason.Envelope, entry.Properties["Reason"]);
        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// An event that <see cref="NatsSubjectValidator"/> rejects, and that a custom mapper lets through, is rejected by
    /// the adapter with the reason <see cref="PublishRejectionReason.Subject"/>, and nothing is published.
    /// </summary>
    /// <param name="organization">The <c>organization</c> extension.</param>
    /// <param name="subject">The CloudEvent <c>subject</c>.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(DottedOrganization, AggregateId)]
    [InlineData(Organization, "order.12345")]
    public async Task EventTheSubjectValidatorRejectsIsRejectedAsSubject(string organization, string subject)
    {
        var stream = StreamId.Create(PlacedNamespace, $"{organization}/{subject}");
        var adapter = CreateAdapter(streamIdMapper: new FixedStreamIdMapper(stream));
        var cloudEvent = CreateEvent(organization: organization, partitionKey: $"{organization}/sales/order/{subject}");
        cloudEvent.Subject = subject;
        var validation = new NatsSubjectValidator().Validate(cloudEvent);

        await Assert.ThrowsAsync<ArgumentException>(
            () => adapter.QueueMessageBatchAsync(stream, [cloudEvent], null, []));

        Assert.False(validation.IsValid);
        var entry = Assert.Single(_logger.Entries);
        Assert.Equal(PublishRejectionReason.Subject, entry.Properties["Reason"]);
        Assert.Empty(_publisher.Published);
    }

    /// <summary>
    /// A queue that isn't one of the provider's queues has no receiver.
    /// </summary>
    [Fact]
    public void CreateReceiverForUnknownQueueThrows()
    {
        var adapter = CreateAdapter();

        Assert.Throws<ArgumentException>(() => adapter.CreateReceiver(QueueId.GetQueueId("other", 6, 0)));
    }

    private static CloudEvent CreateEvent(
        string id = EventId,
        string type = PlacedType,
        string organization = Organization,
        string partitionKey = PartitionKey,
        IEnumerable<CloudEventAttribute>? extensions = null)
    {
        var cloudEvent = new CloudEvent(extensions ?? CloudEventAttributes.KnownExtensions)
        {
            Id = id,
            Source = new Uri("urn:escendit:sales"),
            Type = type,
            Time = new DateTimeOffset(2026, 12, 18, 10, 15, 30, TimeSpan.Zero),
            DataContentType = "application/json",
            DataSchema = new Uri("https://schemas.escendit.com/sales/order-placed/v1.json"),
            Subject = AggregateId,
            Data = JsonDocument.Parse(Data).RootElement,
        };
        if (cloudEvent.GetAttribute(CloudEventAttributes.PartitionKey)?.Type == CloudEventAttributeType.Integer)
        {
            cloudEvent[CloudEventAttributes.PartitionKey] = 6;
        }
        else
        {
            cloudEvent[CloudEventAttributes.PartitionKey] = partitionKey;
        }

        cloudEvent[CloudEventAttributes.Organization] = organization;
        return cloudEvent;
    }

    /// <summary>
    /// Creates an event with one envelope violation of a kind.
    /// </summary>
    private static CloudEvent CreateEventWith(CloudEventViolationKind kind)
    {
        switch (kind)
        {
            case CloudEventViolationKind.Missing:
                {
                    var cloudEvent = CreateEvent();
                    cloudEvent[CloudEventAttributes.PartitionKey] = null;
                    return cloudEvent;
                }

            case CloudEventViolationKind.Empty:
                return CreateEvent(organization: " ");

            case CloudEventViolationKind.WrongType:
                return CreateEvent(
                    extensions:
                    [
                        CloudEventAttribute.CreateExtension(CloudEventAttributes.PartitionKey, CloudEventAttributeType.Integer),
                        CloudEventAttribute.CreateExtension(CloudEventAttributes.Organization, CloudEventAttributeType.String),
                    ]);

            case CloudEventViolationKind.InvalidFormat:
                {
                    var cloudEvent = CreateEvent();
                    cloudEvent[CloudEventAttributes.TraceParent] = "42";
                    return cloudEvent;
                }

            default:
                throw new ArgumentOutOfRangeException(nameof(kind), kind, "Add an event for the new violation kind.");
        }
    }

    private static CloudEvent CreateDottedOrganizationEvent() =>
        CreateEvent(organization: DottedOrganization, partitionKey: $"{DottedOrganization}/sales/order/{AggregateId}");

    private static Activity StartActivity()
    {
        var activity = new Activity("test");
        activity.SetParentId(ParentTraceParent);
        activity.Start();
        return activity;
    }

    private NatsQueueAdapter CreateAdapter(
        NatsStreamOptions? options = null,
        ICloudEventStreamIdMapper? streamIdMapper = null,
        CancellationToken? lifetimeToken = null)
    {
        options ??= new NatsStreamOptions();
        var context = new NatsStreamProviderContext(
            ProviderName,
            options,
            streamIdMapper ?? new DefaultCloudEventStreamIdMapper(),
            new NatsCloudEventFormatter(),
            new FakeTimeProvider(),
            _loggerFactory.Add(_logger).Add(_receiverLogger),
            _meterFactory.CreateMetrics(ProviderName, options.StreamName));
        return new(
            context,
            _publisher,
            new NatsQueueAdapterReceiverFactory(context, _queueMapper, _consumerClient, _publisher),
            lifetimeToken ?? TestContext.Current.CancellationToken);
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
