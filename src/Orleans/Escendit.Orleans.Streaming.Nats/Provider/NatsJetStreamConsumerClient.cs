// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

/// <summary>
/// Creates and binds durable JetStream pull consumers with a JetStream context.
/// </summary>
/// <remarks>
/// The bodies are read as they are, with <see cref="NatsRawSerializer{T}"/>. A fetched message without JetStream
/// metadata (its reply subject isn't a JetStream acknowledgement subject) can't be acked or ordered, so it is
/// dropped.
/// </remarks>
internal sealed class NatsJetStreamConsumerClient : INatsJetStreamConsumerClient
{
    private readonly INatsJSContext _context;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsJetStreamConsumerClient"/> class.
    /// </summary>
    /// <param name="context">The JetStream context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is <see langword="null"/>.</exception>
    public NatsJetStreamConsumerClient(INatsJSContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        _context = context;
    }

    /// <inheritdoc />
    public async ValueTask<INatsPartitionConsumer> CreateOrUpdateConsumerAsync(
        string streamName,
        ConsumerConfig config,
        CancellationToken cancellationToken)
    {
        var consumer = await _context.CreateOrUpdateConsumerAsync(streamName, config, cancellationToken);
        return new PartitionConsumer(consumer);
    }

    /// <summary>
    /// A bound JetStream consumer.
    /// </summary>
    private sealed class PartitionConsumer : INatsPartitionConsumer
    {
        private readonly INatsJSConsumer _consumer;

        public PartitionConsumer(INatsJSConsumer consumer)
        {
            _consumer = consumer;
            LastDeliveredStreamSequence = consumer.Info.Delivered?.StreamSeq ?? 0;
        }

        /// <inheritdoc />
        public ulong LastDeliveredStreamSequence { get; }

        /// <inheritdoc />
        public async ValueTask<IReadOnlyList<NatsReceivedMessage>> FetchNoWaitAsync(
            int maxMessages,
            CancellationToken cancellationToken)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(maxMessages, 1);

            var messages = new List<NatsReceivedMessage>(maxMessages);
            await foreach (var message in _consumer.FetchNoWaitAsync(
                new NatsJSFetchOpts { MaxMsgs = maxMessages },
                NatsRawSerializer<ReadOnlyMemory<byte>>.Default,
                cancellationToken))
            {
                if (message.Metadata is not { } metadata)
                {
                    continue;
                }

                messages.Add(new(
                    message.Subject,
                    message.Headers,
                    message.Data,
                    metadata.Sequence.Stream,
                    metadata.NumDelivered,
                    new Acknowledger(message)));
            }

            return messages;
        }
    }

    /// <summary>
    /// Acknowledges a delivery through the JetStream message.
    /// </summary>
    private sealed class Acknowledger : INatsMessageAcknowledger
    {
        private readonly INatsJSMsg<ReadOnlyMemory<byte>> _message;

        public Acknowledger(INatsJSMsg<ReadOnlyMemory<byte>> message)
        {
            _message = message;
        }

        /// <inheritdoc />
        public ValueTask AckAsync(CancellationToken cancellationToken) =>
            _message.AckAsync(cancellationToken: cancellationToken);

        /// <inheritdoc />
        public ValueTask InProgressAsync(CancellationToken cancellationToken) =>
            _message.AckProgressAsync(cancellationToken: cancellationToken);

        /// <inheritdoc />
        public ValueTask TermAsync(CancellationToken cancellationToken) =>
            _message.AckTerminateAsync(cancellationToken: cancellationToken);
    }
}
