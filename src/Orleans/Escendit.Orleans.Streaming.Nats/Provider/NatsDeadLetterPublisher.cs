// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.Conventions;
using NATS.Client.Core;

/// <summary>
/// Moves messages to the dead-letter stream: publishes a copy with the dead-letter subject and headers
/// (<see cref="NatsDeadLetter"/>), and checks that the dead-letter stream stored it.
/// </summary>
/// <remarks>
/// <para>
/// A message is stored when the acknowledgement has no error and comes from the dead-letter stream. A duplicate
/// counts as stored: the stream already holds the message from an earlier publish with the same
/// <c>Nats-Msg-Id</c>.
/// </para>
/// <para>
/// A failure of the NATS client or a rejected acknowledgement is returned, not thrown, so the caller can leave the
/// message in the event stream, where JetStream delivers it again. A cancellation is thrown. A failure never names
/// the subject or the data: the subject holds the organization and the aggregate ID.
/// </para>
/// </remarks>
internal sealed class NatsDeadLetterPublisher
{
    private readonly INatsJetStreamPublisher _publisher;
    private readonly string _streamName;
    private readonly string _subjectPrefix;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsDeadLetterPublisher"/> class.
    /// </summary>
    /// <param name="publisher">The JetStream publisher.</param>
    /// <param name="deadLetterStreamName">The name of the dead-letter stream.</param>
    /// <param name="deadLetterSubjectPrefix">The first token or tokens of the dead-letter subjects.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public NatsDeadLetterPublisher(
        INatsJetStreamPublisher publisher,
        string deadLetterStreamName,
        string deadLetterSubjectPrefix)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(deadLetterStreamName);
        ArgumentNullException.ThrowIfNull(deadLetterSubjectPrefix);

        _publisher = publisher;
        _streamName = deadLetterStreamName;
        _subjectPrefix = deadLetterSubjectPrefix;
    }

    /// <summary>
    /// Publishes a copy of a message to the dead-letter stream.
    /// </summary>
    /// <param name="message">The message.</param>
    /// <param name="reason">Why the message is dead-lettered (see <see cref="NatsDeadLetter"/>).</param>
    /// <param name="consumerName">The durable consumer the message came from.</param>
    /// <param name="cancellationToken">Cancels the publish.</param>
    /// <returns>Whether the dead-letter stream stored the message, and why not.</returns>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException">The publish was cancelled.</exception>
    public async ValueTask<NatsDeadLetterResult> PublishAsync(
        NatsReceivedMessage message,
        string reason,
        string consumerName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(reason);
        ArgumentNullException.ThrowIfNull(consumerName);

        var subject = NatsDeadLetter.CreateSubject(_subjectPrefix, message.Subject);
        var headers = NatsDeadLetter.CreateHeaders(
            message.Headers,
            reason,
            consumerName,
            message.NumDelivered,
            message.StreamSequence);

        NatsPublishAck ack;
        try
        {
            ack = await _publisher.PublishAsync(subject, message.Data, headers, cancellationToken);
        }
        catch (NatsException exception)
        {
            return new(exception);
        }

        if (ack.ErrorCode is { } errorCode)
        {
            return new(new NatsPublishException(
                $"The dead-letter stream '{_streamName}' rejected message {message.StreamSequence} with error {errorCode}: {ack.ErrorDescription}"));
        }

        if (!string.Equals(ack.Stream, _streamName, StringComparison.Ordinal))
        {
            return new(new NatsPublishException(
                $"Dead-lettered message {message.StreamSequence} was acknowledged by stream '{ack.Stream}', not by the dead-letter stream '{_streamName}'."));
        }

        return default;
    }
}
