// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// The outcome of moving a message to the dead-letter stream.
/// </summary>
/// <param name="Failure">Why the message isn't stored in the dead-letter stream, or <see langword="null"/> if it
/// is.</param>
internal readonly record struct NatsDeadLetterResult(Exception? Failure)
{
    /// <summary>
    /// Gets a value indicating whether the dead-letter stream holds the message.
    /// </summary>
    /// <value><see langword="true"/> if the message is stored, also as a duplicate.</value>
    public bool IsStored => Failure is null;
}
