// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream.Models;

/// <summary>
/// The receiver of one queue: the durable JetStream pull consumer of one partition.
/// </summary>
/// <remarks>
/// <para>
/// <see cref="Initialize(TimeSpan, CancellationToken)"/> creates or updates the durable consumer
/// (<see cref="NatsConsumerConfigFactory"/>) and binds to it. Orleans calls it only once, so if it fails, the next
/// <see cref="GetQueueMessagesAsync(int, CancellationToken)"/> binds instead, and throws while binding fails, so the
/// pulling agent logs the failure and tries again. Each <see cref="GetQueueMessagesAsync(int,
/// CancellationToken)"/> first sends in-progress acks (<c>+WPI</c>) for the pending messages that have reached half
/// their ack wait, and then fetches the available messages without waiting, at most
/// <see cref="NatsStreamOptions.FetchBatchSize"/>. Every message is decoded (<see cref="NatsCloudEventFormatter"/>),
/// mapped to its stream (<see cref="ICloudEventStreamIdMapper"/>), and given a watermark
/// <see cref="NatsStreamSequenceToken"/>.
/// </para>
/// <para>
/// The receiver, not the server, enforces <see cref="NatsStreamOptions.MaxDeliver"/>, and moves messages to the
/// dead-letter stream (<see cref="NatsDeadLetterPublisher"/>), terminating them once it holds them:
/// <list type="bullet">
/// <item><description>A message that can't be decoded at once, with reason <c>decode-failed</c>.</description></item>
/// <item><description>A CloudEvent that can't be mapped is left unacked, and moved at its last delivery, with
/// reason <c>mapping-failed</c>.</description></item>
/// <item><description>A message delivered more often than <see cref="NatsStreamOptions.MaxDeliver"/>, without
/// handing it to Orleans, with reason <c>delivery-failed</c>.</description></item>
/// <item><description>A delivery Orleans gave up on (<see cref="OnDeliveryFailureAsync(StreamSequenceToken?,
/// CancellationToken)"/>) is left unacked, and moved at the last delivery, with reason
/// <c>delivery-failed</c>.</description></item>
/// </list>
/// If the move fails, the message isn't terminated: JetStream delivers it again, and the receiver tries again. The
/// failures are logged without the data or the subject. If converting a message throws any other exception, the fetch
/// fails and none of its messages becomes pending, so JetStream delivers all of them again after their ack wait.
/// </para>
/// <para>
/// Every fetched message is converted in a <see cref="System.Diagnostics.ActivityKind.Consumer"/> span
/// (<see cref="NatsStreamingTelemetry"/>) whose parent is the message's <c>ce-traceparent</c>, so it continues the
/// trace of the publish. A message that can't be decoded or mapped marks the span as an error, with the failure kind
/// or <c>mapping</c>. The span ends when the message is converted: the delivery to the consumers isn't in it. A
/// message that JetStream delivered before is counted as redelivered (<see cref="NatsStreamingMetrics"/>).
/// </para>
/// <para>
/// A message is acked when Orleans reports it delivered (<see cref="MessagesDeliveredAsync(IList{IBatchContainer},
/// CancellationToken)"/>), which happens when the queue cache purges it, not when a consumer has handled it. A failed
/// ack or in-progress ack is logged; the message is delivered again after its ack wait.
/// </para>
/// <para>
/// <see cref="Shutdown(TimeSpan, CancellationToken)"/> cancels a fetch in flight, stops fetching, and forgets the
/// pending messages without acking them, so JetStream delivers them again after their ack wait. The durable consumer
/// stays.
/// </para>
/// <para>
/// When the caller cancels the token of <see cref="GetQueueMessagesAsync(int, CancellationToken)"/>, as the pulling
/// agent does when it stops before it shuts the receiver down, the read returns no messages instead of throwing, so
/// the pulling agent doesn't log the cancellation as a read error. The bind, the in-progress acks, the fetch, and the
/// moves to the dead-letter stream stop, none of the fetched messages becomes pending, and JetStream delivers them
/// again after their ack wait. The messages that were pending stay pending.
/// </para>
/// <para>
/// The pulling agent of the queue calls the receiver on the Orleans scheduler, one thread at a time, so it isn't
/// thread-safe. Calls may interleave at their awaits: <see cref="Shutdown(TimeSpan, CancellationToken)"/> and
/// <see cref="OnDeliveryFailureAsync(StreamSequenceToken?, CancellationToken)"/> may run while a fetch is awaited, so
/// the pending messages are checked again after every await.
/// </para>
/// </remarks>
internal sealed partial class NatsQueueAdapterReceiver : IQueueAdapterReceiver, IDisposable
{
    private readonly string _providerName;
    private readonly string _streamName;
    private readonly ConsumerConfig _consumerConfig;
    private readonly int _fetchBatchSize;
    private readonly TimeSpan _ackWait;
    private readonly TimeSpan[] _backOff;
    private readonly INatsJetStreamConsumerClient _consumerClient;
    private readonly NatsDeadLetterPublisher _deadLetters;
    private readonly int _maxDeliver;
    private readonly ICloudEventStreamIdMapper _streamIdMapper;
    private readonly NatsCloudEventFormatter _formatter;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<NatsQueueAdapterReceiver> _logger;
    private readonly NatsStreamingMetrics _metrics;
    private readonly Dictionary<ulong, PendingMessage> _pending = [];
    private readonly CancellationTokenSource _shutdown = new();

    private INatsPartitionConsumer? _consumer;
    private ulong _watermark;
    private int _redeliveryIndex;
    private bool _stopped;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsQueueAdapterReceiver"/> class.
    /// </summary>
    /// <param name="context">The provider-wide services: the name, the options, the mapper, the formatter, the clock
    /// of the in-progress acks, and the logger factory.</param>
    /// <param name="partition">The partition of the queue. Must not be negative.</param>
    /// <param name="consumerClient">Creates and binds the durable consumer.</param>
    /// <param name="publisher">Publishes the messages the receiver moves to the dead-letter stream.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="partition"/> is negative.</exception>
    public NatsQueueAdapterReceiver(
        NatsStreamProviderContext context,
        int partition,
        INatsJetStreamConsumerClient consumerClient,
        INatsJetStreamPublisher publisher)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(consumerClient);
        ArgumentNullException.ThrowIfNull(publisher);

        var options = context.Options;
        _providerName = context.Name;
        _streamName = options.StreamName;
        _consumerConfig = NatsConsumerConfigFactory.Create(options, partition);
        _fetchBatchSize = options.FetchBatchSize;
        _ackWait = options.AckWait;
        _backOff = [.. options.BackOff];
        _consumerClient = consumerClient;
        _deadLetters = new(publisher, options.DeadLetterStreamName, options.DeadLetterSubjectPrefix);
        _maxDeliver = options.MaxDeliver;
        _streamIdMapper = context.StreamIdMapper;
        _formatter = context.Formatter;
        _timeProvider = context.TimeProvider;
        _logger = context.LoggerFactory.CreateLogger<NatsQueueAdapterReceiver>();
        _metrics = context.Metrics;
    }

    /// <summary>
    /// Gets the name of the durable consumer.
    /// </summary>
    /// <value>The consumer name.</value>
    public string ConsumerName => _consumerConfig.Name!;

    /// <inheritdoc />
    public Task Initialize(TimeSpan timeout) => Initialize(timeout, CancellationToken.None);

    /// <inheritdoc />
    /// <exception cref="OperationCanceledException">The timeout elapsed, or the receiver was shut down.</exception>
    public async Task Initialize(TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var timeoutSource = new CancellationTokenSource(timeout, _timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            timeoutSource.Token,
            _shutdown.Token);

        await BindAsync(linked.Token);
    }

    /// <inheritdoc />
    public Task<IList<IBatchContainer>> GetQueueMessagesAsync(int maxCount) =>
        GetQueueMessagesAsync(maxCount, CancellationToken.None);

    /// <inheritdoc />
    public async Task<IList<IBatchContainer>> GetQueueMessagesAsync(int maxCount, CancellationToken cancellationToken)
    {
        if (_stopped || await GetOrBindConsumerAsync(cancellationToken) is not { } consumer)
        {
            return [];
        }

        await SendInProgressAcksAsync(cancellationToken);

        var batchSize = maxCount < 0 ? _fetchBatchSize : Math.Min(maxCount, _fetchBatchSize);
        if (batchSize == 0 || _stopped || cancellationToken.IsCancellationRequested)
        {
            return [];
        }

        IReadOnlyList<NatsReceivedMessage> messages;
        using (var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdown.Token))
        {
            try
            {
                messages = await consumer.FetchNoWaitAsync(batchSize, linked.Token);
            }
            catch (OperationCanceledException) when (IsCancelled(cancellationToken))
            {
                return [];
            }
        }

        if (_stopped)
        {
            return [];
        }

        // The fetched messages become pending only once the whole batch has been converted: if a conversion throws,
        // none of them reaches Orleans, so none may be kept alive by in-progress acks.
        var containers = new List<IBatchContainer>(messages.Count);
        var fetched = new List<(ulong StreamSequence, PendingMessage Pending)>(messages.Count);
        var deadLetters = new List<(NatsReceivedMessage Message, string Reason)>();
        foreach (var message in messages)
        {
            var converted = Convert(message);
            if (converted.Container is { } container)
            {
                containers.Add(container);
                fetched.Add((
                    message.StreamSequence,
                    new(container.SequenceToken, message, _timeProvider.GetUtcNow())));
            }
            else if (converted.DeadLetterReason is { } reason)
            {
                deadLetters.Add((message, reason));
            }
        }

        // The dead letters are moved before the fetched messages become pending: if a move is cancelled, none of
        // them reaches Orleans, and JetStream delivers all of them again after their ack wait.
        if (!await DeadLetterAllAsync(deadLetters, cancellationToken))
        {
            return [];
        }

        foreach (var (streamSequence, pending) in fetched)
        {
            _pending[streamSequence] = pending;
        }

        return containers;
    }

    /// <inheritdoc />
    public Task MessagesDeliveredAsync(IList<IBatchContainer> messages) =>
        MessagesDeliveredAsync(messages, CancellationToken.None);

    /// <inheritdoc />
    public async Task MessagesDeliveredAsync(IList<IBatchContainer> messages, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);

        foreach (var message in messages)
        {
            if (message is not NatsBatchContainer container
                || !_pending.TryGetValue(container.SequenceToken.StreamSequence, out var pending)
                || !pending.Token.Equals(container.SequenceToken))
            {
                // Not ours, already acked, or an earlier delivery of a message that was delivered again since.
                continue;
            }

            _pending.Remove(container.SequenceToken.StreamSequence);
            try
            {
                await pending.Message.Acknowledger.AckAsync(cancellationToken);
            }
            catch (NatsException exception)
            {
                LogAckFailed(exception, _providerName, ConsumerName, container.SequenceToken.StreamSequence);
            }
        }
    }

    /// <summary>
    /// Handles a delivery of a message to a stream consumer that Orleans gave up on.
    /// </summary>
    /// <param name="sequenceToken">The token of the message, or <see langword="null"/> if Orleans has none.</param>
    /// <param name="cancellationToken">Cancels the move to the dead-letter stream.</param>
    /// <returns>A task that completes when the failure is handled.</returns>
    /// <remarks>
    /// <para>
    /// The delivery is no longer pending: it's never acked, and gets no more in-progress acks. Before
    /// <see cref="NatsStreamOptions.MaxDeliver"/>, that's all: JetStream delivers it again after its back-off. At
    /// the last delivery, it's moved to the dead-letter stream with reason <c>delivery-failed</c>, and then
    /// terminated; if the move fails, it isn't terminated, and JetStream delivers it again, so the next fetch moves
    /// it.
    /// </para>
    /// <para>
    /// A token that isn't the one of a pending delivery is ignored: one of another provider, an earlier delivery, a
    /// failure reported before for another subscription, or one reported after the receiver shut down.
    /// </para>
    /// </remarks>
    public async Task OnDeliveryFailureAsync(StreamSequenceToken? sequenceToken, CancellationToken cancellationToken)
    {
        if (_stopped
            || sequenceToken is not NatsStreamSequenceToken token
            || !_pending.TryGetValue(token.StreamSequence, out var pending)
            || !pending.Token.Equals(token))
        {
            return;
        }

        // Removed before any await, so a failure reported for another subscription in the meantime is ignored.
        _pending.Remove(token.StreamSequence);
        var message = pending.Message;
        if (message.NumDelivered < (ulong)_maxDeliver)
        {
            LogDeliveryFailed(_providerName, ConsumerName, message.StreamSequence, message.NumDelivered);
            return;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdown.Token);
        try
        {
            await DeadLetterAsync(message, NatsDeadLetter.DeliveryFailedReason, linked.Token);
        }
        catch (OperationCanceledException) when (_shutdown.IsCancellationRequested)
        {
            // Shut down while moving it: JetStream delivers the message again, and the next receiver moves it.
        }
    }

    /// <inheritdoc />
    public Task Shutdown(TimeSpan timeout) => Shutdown(timeout, CancellationToken.None);

    /// <inheritdoc />
    public async Task Shutdown(TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (_stopped)
        {
            return;
        }

        _stopped = true;
        _pending.Clear();
        _consumer = null;
        await _shutdown.CancelAsync();
        Dispose();
    }

    /// <summary>
    /// Releases the cancellation source of the receiver. <see cref="Shutdown(TimeSpan, CancellationToken)"/> calls
    /// it; the receiver can't be initialized again afterwards.
    /// </summary>
    public void Dispose() => _shutdown.Dispose();

    /// <summary>
    /// Creates or updates the durable consumer, binds to it, and starts the watermark at its last delivered stream
    /// sequence.
    /// </summary>
    private async Task<INatsPartitionConsumer> BindAsync(CancellationToken cancellationToken)
    {
        var consumer = await _consumerClient.CreateOrUpdateConsumerAsync(_streamName, _consumerConfig, cancellationToken);

        _consumer = consumer;
        _watermark = consumer.LastDeliveredStreamSequence;
        _redeliveryIndex = 0;
        return consumer;
    }

    /// <summary>
    /// Converts a fetched message: to a container for Orleans, to a dead letter with its reason, or to neither, when
    /// the message is left unacked for JetStream to deliver again.
    /// </summary>
    private Conversion Convert(NatsReceivedMessage message)
    {
        // Counted before the conversion, so a redelivered message that can't be converted is counted too.
        if (message.NumDelivered > 1)
        {
            _metrics.RecordRedelivered(ConsumerName);
        }

        using var activity = NatsStreamingTelemetry.StartReceive(
            message.Headers,
            message.Subject,
            ConsumerName,
            message.StreamSequence,
            message.NumDelivered);

        var decoded = _formatter.Decode(message.Headers, message.Data);
        if (!decoded.IsSuccess)
        {
            var failure = decoded.Failure.Value;
            NatsStreamingTelemetry.SetError(activity, failure.Kind.ToString());
            ForgetPending(message);
            LogUndecodable(_providerName, ConsumerName, message.StreamSequence, failure.Kind, failure.Name);

            // Decoding is deterministic: another delivery can't succeed, so the message goes to the dead letters now.
            return new(Container: null, NatsDeadLetter.DecodeFailedReason);
        }

        var cloudEvent = decoded.CloudEvent;
        activity?.SetTag(NatsStreamingTelemetry.MessagingMessageId, cloudEvent.Id);
        StreamId streamId;
        try
        {
            streamId = _streamIdMapper.GetStreamId(cloudEvent);
        }
        catch (ArgumentException)
        {
            NatsStreamingTelemetry.SetError(activity, "mapping");
            ForgetPending(message);
            LogUnmappable(_providerName, ConsumerName, message.StreamSequence, cloudEvent.Id, message.NumDelivered);

            // The mapper may accept the event at a later delivery, so it's retried with the back-off until the last.
            return message.NumDelivered >= (ulong)_maxDeliver
                ? new(Container: null, NatsDeadLetter.MappingFailedReason)
                : default;
        }

        if (message.NumDelivered > (ulong)_maxDeliver)
        {
            // Delivered to Orleans MaxDeliver times already: the dead-letter publish of the last delivery failed, or
            // the delivery was interrupted. The server doesn't limit the deliveries, so the provider does.
            ForgetPending(message);
            return new(Container: null, NatsDeadLetter.DeliveryFailedReason);
        }

        return new(new NatsBatchContainer(streamId, NextToken(message.StreamSequence), cloudEvent), DeadLetterReason: null);
    }

    /// <summary>
    /// Gets the bound consumer, or binds it: Orleans calls Initialize only once, so a receiver whose Initialize failed
    /// binds here. A failure propagates, so the pulling agent logs it and tries again.
    /// </summary>
    /// <returns>The consumer, or <see langword="null"/> if the receiver was shut down or the caller cancelled the bind
    /// meanwhile.</returns>
    private async Task<INatsPartitionConsumer?> GetOrBindConsumerAsync(CancellationToken cancellationToken)
    {
        if (_consumer is { } bound)
        {
            return bound;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdown.Token);
        try
        {
            var consumer = await BindAsync(linked.Token);
            return _stopped ? null : consumer;
        }
        catch (OperationCanceledException) when (IsCancelled(cancellationToken))
        {
            return null;
        }
    }

    /// <summary>
    /// Moves the dead letters of a fetch to the dead-letter stream, one at a time.
    /// </summary>
    /// <returns><see langword="false"/> if the receiver was shut down or the caller cancelled the moves meanwhile, so
    /// the fetch returns nothing.</returns>
    private async Task<bool> DeadLetterAllAsync(
        List<(NatsReceivedMessage Message, string Reason)> deadLetters,
        CancellationToken cancellationToken)
    {
        if (deadLetters.Count == 0)
        {
            return true;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdown.Token);
        try
        {
            foreach (var (message, reason) in deadLetters)
            {
                await DeadLetterAsync(message, reason, linked.Token);
                if (_stopped)
                {
                    return false;
                }
            }
        }
        catch (OperationCanceledException) when (IsCancelled(cancellationToken))
        {
            return false;
        }

        return true;
    }

    /// <summary>
    /// Moves a message to the dead-letter stream, and terminates it once the dead-letter stream holds it. If the
    /// publish fails, the message isn't terminated, so JetStream delivers it again.
    /// </summary>
    private async Task DeadLetterAsync(NatsReceivedMessage message, string reason, CancellationToken cancellationToken)
    {
        var result = await _deadLetters.PublishAsync(message, reason, ConsumerName, cancellationToken);
        if (result.Failure is { } failure)
        {
            LogDeadLetterFailed(failure, _providerName, ConsumerName, message.StreamSequence, message.NumDelivered, reason);
            return;
        }

        _metrics.RecordDeadLettered(ConsumerName, reason);
        LogDeadLettered(_providerName, ConsumerName, message.StreamSequence, message.NumDelivered, reason);
        try
        {
            await message.Acknowledger.TermAsync(cancellationToken);
        }
        catch (NatsException exception)
        {
            LogTermFailed(exception, _providerName, ConsumerName, message.StreamSequence);
        }
    }

    /// <summary>
    /// Gives a fetched message its token: a message in order raises the watermark, and a redelivery of an older
    /// message gets the next redelivery index under it.
    /// </summary>
    private NatsStreamSequenceToken NextToken(ulong streamSequence)
    {
        if (streamSequence > _watermark)
        {
            _watermark = streamSequence;
            _redeliveryIndex = 0;
        }
        else
        {
            _redeliveryIndex++;
        }

        return new(streamSequence, _watermark, _redeliveryIndex);
    }

    /// <summary>
    /// Gets a value indicating whether a read step was cancelled: by <see cref="Shutdown(TimeSpan,
    /// CancellationToken)"/>, or by the caller, as the pulling agent does when it stops before it shuts the receiver
    /// down. A cancelled read returns no messages instead of throwing, so the pulling agent doesn't log it as a read
    /// error. A cancellation that comes from neither still propagates.
    /// </summary>
    private bool IsCancelled(CancellationToken cancellationToken) =>
        _shutdown.IsCancellationRequested || cancellationToken.IsCancellationRequested;

    /// <summary>
    /// Forgets an earlier delivery of a message the receiver doesn't hand to Orleans, so that delivery is neither
    /// acked nor kept alive by in-progress acks.
    /// </summary>
    private void ForgetPending(NatsReceivedMessage message) =>
        _pending.Remove(message.StreamSequence);

    /// <summary>
    /// Sends in-progress acks for the pending messages that have reached half their ack wait. Stops when the receiver
    /// is shut down or the caller cancels, and leaves the remaining messages pending.
    /// </summary>
    private async Task SendInProgressAcksAsync(CancellationToken cancellationToken)
    {
        var now = _timeProvider.GetUtcNow();
        foreach (var (streamSequence, pending) in _pending.ToArray())
        {
            if (now - pending.LastActivity < GetAckWait(pending.Message.NumDelivered) / 2)
            {
                continue;
            }

            try
            {
                await pending.Message.Acknowledger.InProgressAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (IsCancelled(cancellationToken))
            {
                return;
            }
            catch (NatsException exception)
            {
                LogInProgressFailed(exception, _providerName, ConsumerName, streamSequence);
            }

            if (_stopped)
            {
                return;
            }

            if (_pending.TryGetValue(streamSequence, out var current) && ReferenceEquals(current, pending))
            {
                _pending[streamSequence] = pending with { LastActivity = now };
            }
        }
    }

    /// <summary>
    /// Gets the ack wait the server applies to a delivery: the back-off entry of the delivery, the last entry after
    /// the back-off, or <see cref="NatsStreamOptions.AckWait"/> without a back-off.
    /// </summary>
    private TimeSpan GetAckWait(ulong numDelivered)
    {
        if (_backOff.Length == 0)
        {
            return _ackWait;
        }

        var index = numDelivered == 0 ? 0 : (int)Math.Min(numDelivered - 1, (ulong)(_backOff.Length - 1));
        return _backOff[index];
    }

    /// <summary>
    /// A converted message: a container for Orleans, or the reason to move it to the dead-letter stream, or neither.
    /// </summary>
    /// <param name="Container">The container, or <see langword="null"/>.</param>
    /// <param name="DeadLetterReason">The dead-letter reason, or <see langword="null"/>.</param>
    private readonly record struct Conversion(NatsBatchContainer? Container, string? DeadLetterReason);

    /// <summary>
    /// A message the receiver handed to Orleans and hasn't acked yet.
    /// </summary>
    /// <param name="Token">The token of the delivery's container.</param>
    /// <param name="Message">The delivery: its acknowledger and delivery count, and the subject, headers, and body
    /// a failed last delivery is moved to the dead-letter stream with.</param>
    /// <param name="LastActivity">When the message was fetched, or last sent an in-progress ack.</param>
    private sealed record PendingMessage(
        NatsStreamSequenceToken Token,
        NatsReceivedMessage Message,
        DateTimeOffset LastActivity);
}
