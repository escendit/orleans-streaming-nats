// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// Acknowledges one delivery of a JetStream message.
/// </summary>
internal interface INatsMessageAcknowledger
{
    /// <summary>
    /// Acknowledges the message: the server doesn't deliver it again.
    /// </summary>
    /// <param name="cancellationToken">Cancels the acknowledgement.</param>
    /// <returns>A task that completes when the acknowledgement is sent.</returns>
    ValueTask AckAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Tells the server the message is still being processed (<c>+WPI</c>), which restarts its ack wait.
    /// </summary>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>A task that completes when the request is sent.</returns>
    ValueTask InProgressAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Terminates the message (<c>+TERM</c>): the server doesn't deliver it again, whatever the delivery count.
    /// </summary>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>A task that completes when the request is sent.</returns>
    ValueTask TermAsync(CancellationToken cancellationToken);
}
