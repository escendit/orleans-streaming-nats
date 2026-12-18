// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// A durable JetStream pull consumer of one partition.
/// </summary>
internal interface INatsPartitionConsumer
{
    /// <summary>
    /// Gets the stream sequence of the last message the server delivered to this consumer, when it was bound.
    /// </summary>
    /// <value>The stream sequence, or 0 if the consumer hasn't delivered a message yet.</value>
    ulong LastDeliveredStreamSequence { get; }

    /// <summary>
    /// Fetches the messages that are available now, without waiting for more.
    /// </summary>
    /// <param name="maxMessages">The maximum number of messages. Must be at least 1.</param>
    /// <param name="cancellationToken">Cancels the fetch.</param>
    /// <returns>The messages, in delivery order; empty if none are available.</returns>
    ValueTask<IReadOnlyList<NatsReceivedMessage>> FetchNoWaitAsync(int maxMessages, CancellationToken cancellationToken);
}
