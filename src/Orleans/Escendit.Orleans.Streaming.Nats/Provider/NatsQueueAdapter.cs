// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using System.Diagnostics;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;

/// <summary>
/// The queue adapter of the NATS JetStream stream provider: publishes the CloudEvents of a stream to JetStream, and
/// creates the receiver of each queue.
/// </summary>
/// <remarks>
/// <para>
/// <see cref="QueueMessageBatchAsync{T}"/> checks every item of the batch before it publishes any:
/// </para>
/// <list type="number">
/// <item><description>The item must be a <see cref="CloudEvent"/>; otherwise <see cref="ArgumentException"/>.</description></item>
/// <item><description>The envelope must be valid (<see cref="CloudEventEnvelopeValidator"/>, with <c>traceparent</c>
/// optional); otherwise <see cref="ArgumentException"/>.</description></item>
/// <item><description>The <c>organization</c> must be the organization of the stream key; otherwise
/// <see cref="OrganizationMismatchException"/>.</description></item>
/// <item><description>The <see cref="ICloudEventStreamIdMapper"/> must map the event to the stream; otherwise
/// <see cref="StreamMappingMismatchException"/>, or the mapper's <see cref="ArgumentException"/>.</description></item>
/// <item><description>The event's attributes must make a valid NATS subject (<see cref="NatsSubjectBuilder"/>), which
/// a custom mapper may not have checked; otherwise <see cref="ArgumentException"/>.</description></item>
/// <item><description>An event without <c>traceparent</c> gets the trace context of <see cref="Activity.Current"/>,
/// if there is one. The caller's CloudEvent isn't changed.</description></item>
/// </list>
/// <para>
/// Then the events are published in order, in binary mode, to their subject, with their <c>id</c> as
/// <c>Nats-Msg-Id</c>. Every acknowledgement is checked: a duplicate is a success, and an error or an acknowledgement
/// from another stream than <see cref="NatsStreamOptions.StreamName"/> throws <see cref="NatsPublishException"/>, and
/// so does a failure of the NATS client (a <see cref="NatsException"/>, kept as the inner exception). A cancellation
/// stays an <see cref="OperationCanceledException"/>. A publish that fails leaves the events before it stored; publishing the batch again is safe, because JetStream
/// drops the duplicates within <see cref="NatsStreamOptions.DuplicateWindow"/>.
/// </para>
/// <para>
/// Rejections are logged with the reason, the event <c>id</c>, and the stream namespace only: never the data, the
/// organization, or the aggregate ID.
/// </para>
/// <para>
/// <see cref="CreateReceiver(QueueId)"/> creates a <see cref="NatsQueueAdapterReceiver"/> for the partition of the
/// queue with the <see cref="NatsQueueAdapterReceiverFactory"/>, which consumes it through the durable consumer of that
/// partition.
/// </para>
/// </remarks>
internal sealed partial class NatsQueueAdapter : IQueueAdapter
{
    private readonly string _streamName;
    private readonly INatsJetStreamPublisher _publisher;
    private readonly ICloudEventStreamIdMapper _streamIdMapper;
    private readonly NatsCloudEventFormatter _formatter;
    private readonly NatsSubjectBuilder _subjectBuilder;
    private readonly CloudEventEnvelopeValidator _validator = new(requireTraceParent: false);
    private readonly ILogger<NatsQueueAdapter> _logger;
    private readonly NatsQueueAdapterReceiverFactory _receiverFactory;
    private readonly CancellationToken _lifetimeToken;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsQueueAdapter"/> class.
    /// </summary>
    /// <param name="context">The provider-wide services: the name, the options, the mapper, the formatter, and the
    /// logger factory.</param>
    /// <param name="publisher">The JetStream publisher.</param>
    /// <param name="receiverFactory">Creates the receiver of each queue.</param>
    /// <param name="lifetimeToken">Cancelled when the provider shuts down; passed to every publish.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The subject options are invalid.</exception>
    public NatsQueueAdapter(
        NatsStreamProviderContext context,
        INatsJetStreamPublisher publisher,
        NatsQueueAdapterReceiverFactory receiverFactory,
        CancellationToken lifetimeToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(receiverFactory);

        var options = context.Options;
        Name = context.Name;
        _streamName = options.StreamName;
        _publisher = publisher;
        _streamIdMapper = context.StreamIdMapper;
        _formatter = context.Formatter;
        _subjectBuilder = new(options.SubjectPrefix, options.PartitionCount, options.TypePrefix);
        _logger = context.LoggerFactory.CreateLogger<NatsQueueAdapter>();
        _receiverFactory = receiverFactory;
        _lifetimeToken = lifetimeToken;
    }

    /// <inheritdoc />
    public string Name { get; }

    /// <inheritdoc />
    public bool IsRewindable => false;

    /// <inheritdoc />
    public StreamProviderDirection Direction => StreamProviderDirection.ReadWrite;

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="events"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="token"/> isn't <see langword="null"/>, an item isn't a
    /// CloudEvent, an envelope is invalid, an event can't be mapped to a stream, or its attributes don't make a valid
    /// subject.</exception>
    /// <exception cref="OperationCanceledException">The adapter's lifetime token is cancelled.</exception>
    /// <exception cref="OrganizationMismatchException">An event belongs to another organization than the
    /// stream.</exception>
    /// <exception cref="StreamMappingMismatchException">An event maps to another stream.</exception>
    /// <exception cref="NatsPublishException">JetStream didn't store an event, or the NATS client failed to publish it
    /// (a <see cref="NatsException"/>, kept as the inner exception).</exception>
    public async Task QueueMessageBatchAsync<T>(
        StreamId streamId,
        IEnumerable<T> events,
        StreamSequenceToken? token,
        Dictionary<string, object>? requestContext)
    {
        ArgumentNullException.ThrowIfNull(events);
        if (token is not null)
        {
            throw new ArgumentException("The NATS stream provider doesn't support a sequence token on publish.", nameof(token));
        }

        _lifetimeToken.ThrowIfCancellationRequested();

        // Check the whole batch first, so nothing is published when an item is rejected.
        var messages = new List<PreparedMessage>();
        foreach (var item in events)
        {
            messages.Add(Prepare(streamId, item, nameof(events)));
        }

        foreach (var message in messages)
        {
            NatsPublishAck ack;
            try
            {
                ack = await _publisher.PublishAsync(message.Subject, message.Data, message.Headers, _lifetimeToken);
            }
            catch (NatsException exception)
            {
                // The message names the event only: the subject holds the organization and the aggregate ID, and the
                // client's message can hold a server URL with credentials. The client's failure is the inner exception.
                throw new NatsPublishException(
                    $"The NATS client failed to publish CloudEvent '{message.EventId}'; see the inner exception.",
                    exception);
            }

            ThrowIfNotStored(ack, message.EventId);
        }
    }

    /// <inheritdoc />
    /// <returns>A <see cref="NatsQueueAdapterReceiver"/> for the partition of the queue.</returns>
    /// <exception cref="ArgumentException"><paramref name="queueId"/> isn't a queue of this provider.</exception>
    public IQueueAdapterReceiver CreateReceiver(QueueId queueId) =>
        _receiverFactory.Create(queueId);

    private PreparedMessage Prepare<T>(StreamId streamId, T item, string paramName)
    {
        var streamNamespace = streamId.GetNamespace();
        if (item is not CloudEvent cloudEvent)
        {
            LogRejected(Name, PublishRejectionReason.NotACloudEvent, cloudEventId: null, streamNamespace);
            throw new ArgumentException(
                $"The NATS stream provider publishes only CloudEvents, not '{item?.GetType().FullName ?? "null"}'.",
                paramName);
        }

        var validation = _validator.Validate(cloudEvent);
        if (!validation.IsValid)
        {
            LogRejected(Name, PublishRejectionReason.Envelope, cloudEvent.Id, streamNamespace);
            throw new ArgumentException(
                $"The CloudEvent envelope is invalid: {string.Join(" ", validation.Violations)}",
                paramName);
        }

        try
        {
            OrganizationGuard.ThrowIfMismatch(streamId, (string)cloudEvent[CloudEventAttributes.Organization]!);
        }
        catch (OrganizationMismatchException)
        {
            LogRejected(Name, PublishRejectionReason.Organization, cloudEvent.Id, streamNamespace);
            throw;
        }

        ThrowIfMappedElsewhere(streamId, cloudEvent);

        string subject;
        try
        {
            subject = _subjectBuilder.Build(cloudEvent);
        }
        catch (ArgumentException)
        {
            LogRejected(Name, PublishRejectionReason.Subject, cloudEvent.Id, streamNamespace);
            throw;
        }

        var encoded = _formatter.Encode(cloudEvent);
        TraceContextHeaders.AddIfMissing(encoded.Headers, Activity.Current);

        return new(cloudEvent.Id!, subject, encoded.Headers, encoded.Data);
    }

    private void ThrowIfMappedElsewhere(StreamId streamId, CloudEvent cloudEvent)
    {
        StreamId mapped;
        try
        {
            mapped = _streamIdMapper.GetStreamId(cloudEvent);
        }
        catch (ArgumentException)
        {
            LogRejected(Name, PublishRejectionReason.Mapping, cloudEvent.Id, streamId.GetNamespace());
            throw;
        }

        if (!mapped.Equals(streamId))
        {
            LogRejected(Name, PublishRejectionReason.Mapping, cloudEvent.Id, streamId.GetNamespace());

            // The keys hold the organization and the aggregate ID, so the message names the namespaces only.
            throw new StreamMappingMismatchException(
                $"The CloudEvent maps to a stream in namespace '{mapped.GetNamespace()}', not to the target stream in namespace '{streamId.GetNamespace()}'.");
        }
    }

    private void ThrowIfNotStored(NatsPublishAck ack, string eventId)
    {
        if (ack.ErrorCode is { } errorCode)
        {
            throw new NatsPublishException(
                $"JetStream rejected CloudEvent '{eventId}' with error {errorCode}: {ack.ErrorDescription}");
        }

        if (!string.Equals(ack.Stream, _streamName, StringComparison.Ordinal))
        {
            throw new NatsPublishException(
                $"CloudEvent '{eventId}' was acknowledged by stream '{ack.Stream}', not by stream '{_streamName}'.");
        }
    }

    /// <summary>
    /// An event ready to publish.
    /// </summary>
    /// <param name="EventId">The CloudEvent <c>id</c>.</param>
    /// <param name="Subject">The subject.</param>
    /// <param name="Headers">The headers.</param>
    /// <param name="Data">The body.</param>
    private readonly record struct PreparedMessage(
        string EventId,
        string Subject,
        NatsHeaders Headers,
        ReadOnlyMemory<byte> Data);
}
