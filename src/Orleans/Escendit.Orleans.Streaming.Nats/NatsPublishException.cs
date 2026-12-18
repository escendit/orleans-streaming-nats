// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats;

/// <summary>
/// The exception thrown when JetStream doesn't store a published event: the acknowledgement reports an error, or
/// comes from another stream than the configured one, or the NATS client fails to publish it, for example without a
/// connection or without responders. A failure of the NATS client is the <see cref="Exception.InnerException"/>.
/// </summary>
/// <remarks>
/// The events of the batch before this one are stored. Publishing again is safe: JetStream drops an event with an
/// already seen <c>Nats-Msg-Id</c> within the duplicate window.
/// </remarks>
[GenerateSerializer]
[Alias("Escendit.Orleans.Streaming.Nats.NatsPublishException")]
public sealed class NatsPublishException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="NatsPublishException"/> class.
    /// </summary>
    public NatsPublishException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsPublishException"/> class with a message.
    /// </summary>
    /// <param name="message">The message.</param>
    public NatsPublishException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsPublishException"/> class with a message and the exception that caused it.
    /// </summary>
    /// <param name="message">The message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public NatsPublishException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
