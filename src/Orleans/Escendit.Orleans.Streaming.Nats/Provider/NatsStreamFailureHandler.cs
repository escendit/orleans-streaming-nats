// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.Configuration;
using global::Orleans.Runtime;
using global::Orleans.Streams;

/// <summary>
/// The delivery failure handler of one queue: hands a failed delivery to the current receiver of the queue, which
/// leaves the message for JetStream to deliver again, or moves it to the dead-letter stream after the last delivery.
/// </summary>
/// <remarks>
/// <para>
/// Orleans calls <see cref="OnDeliveryFailure(GuidId, string, StreamId, StreamSequenceToken)"/> after it gave up
/// delivering a message to a subscription (see <c>StreamPullingAgentOptions.MaxEventDeliveryTime</c>), once per
/// failing subscription, with the token of the message. The receiver of the queue is looked up then, so the handler
/// works whatever the order in which Orleans creates the handler and the receiver, and reaches a receiver created
/// again for the queue.
/// </para>
/// <para>
/// The handler never faults the subscription: the consumer keeps receiving later events, and the failed one is
/// delivered again by JetStream, to every subscription of its stream, or ends up in the dead-letter stream
/// (<see cref="NatsStreamOptions.MaxDeliver"/>). A subscription failure changes no message.
/// </para>
/// </remarks>
internal sealed class NatsStreamFailureHandler : IStreamFailureHandler
{
    private readonly QueueId _queueId;
    private readonly NatsQueueAdapterReceiverFactory _receivers;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamFailureHandler"/> class.
    /// </summary>
    /// <param name="queueId">The queue whose failures the handler handles.</param>
    /// <param name="receivers">Creates the receivers of the provider, and finds the current one of a queue.</param>
    /// <exception cref="ArgumentNullException"><paramref name="receivers"/> is <see langword="null"/>.</exception>
    public NatsStreamFailureHandler(QueueId queueId, NatsQueueAdapterReceiverFactory receivers)
    {
        ArgumentNullException.ThrowIfNull(receivers);

        _queueId = queueId;
        _receivers = receivers;
    }

    /// <inheritdoc />
    /// <value>Always <see langword="false"/>.</value>
    public bool ShouldFaultSubsriptionOnError => false;

    /// <inheritdoc />
    public Task OnDeliveryFailure(
        GuidId subscriptionId,
        string streamProviderName,
        StreamId streamIdentity,
        StreamSequenceToken? sequenceToken) =>
        _receivers.TryGetReceiver(_queueId, out var receiver)
            ? receiver.OnDeliveryFailureAsync(sequenceToken, CancellationToken.None)
            : Task.CompletedTask;

    /// <inheritdoc />
    public Task OnSubscriptionFailure(
        GuidId subscriptionId,
        string streamProviderName,
        StreamId streamIdentity,
        StreamSequenceToken? sequenceToken) =>
        Task.CompletedTask;
}
