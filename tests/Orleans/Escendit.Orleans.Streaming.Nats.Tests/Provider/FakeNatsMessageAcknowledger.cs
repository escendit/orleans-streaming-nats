// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// An in-memory <see cref="INatsMessageAcknowledger"/>: counts the acks and the in-progress acks of one delivery.
/// </summary>
internal sealed class FakeNatsMessageAcknowledger : INatsMessageAcknowledger
{
    /// <summary>
    /// Gets the number of acks.
    /// </summary>
    /// <value>The number of acks, failed ones included.</value>
    public int Acks { get; private set; }

    /// <summary>
    /// Gets the number of in-progress acks (<c>+WPI</c>).
    /// </summary>
    /// <value>The number of in-progress acks, failed ones included.</value>
    public int InProgressAcks { get; private set; }

    /// <summary>
    /// Gets or sets the exception every ack and in-progress ack throws, or <see langword="null"/>.
    /// </summary>
    /// <value>The exception.</value>
    public Exception? Exception { get; set; }

    /// <inheritdoc />
    public ValueTask AckAsync(CancellationToken cancellationToken)
    {
        Acks++;
        return Exception is null ? ValueTask.CompletedTask : ValueTask.FromException(Exception);
    }

    /// <inheritdoc />
    public ValueTask InProgressAsync(CancellationToken cancellationToken)
    {
        InProgressAcks++;
        return Exception is null ? ValueTask.CompletedTask : ValueTask.FromException(Exception);
    }
}
