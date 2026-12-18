// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats;

/// <summary>
/// The exception thrown when an event is published to a stream it doesn't map to: the
/// <see cref="Mapping.ICloudEventStreamIdMapper"/> maps the CloudEvent to another stream.
/// </summary>
/// <remarks>
/// Nothing of the batch is published. The message names the stream namespaces, but not the stream keys.
/// </remarks>
[GenerateSerializer]
[Alias("Escendit.Orleans.Streaming.Nats.StreamMappingMismatchException")]
public sealed class StreamMappingMismatchException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="StreamMappingMismatchException"/> class.
    /// </summary>
    public StreamMappingMismatchException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="StreamMappingMismatchException"/> class with a message.
    /// </summary>
    /// <param name="message">The message.</param>
    public StreamMappingMismatchException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="StreamMappingMismatchException"/> class with a message and the exception that caused it.
    /// </summary>
    /// <param name="message">The message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public StreamMappingMismatchException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
