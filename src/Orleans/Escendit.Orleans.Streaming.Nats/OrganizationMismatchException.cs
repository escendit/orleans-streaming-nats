// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats;

/// <summary>
/// The exception thrown when an event is published to a stream of another organization: the <c>organization</c>
/// extension of the CloudEvent isn't the organization in the stream key <c>{organization}/{aggregate-id}</c>.
/// </summary>
/// <remarks>
/// Nothing of the batch is published. The message names the stream namespace, but not the organizations.
/// </remarks>
[GenerateSerializer]
[Alias("Escendit.Orleans.Streaming.Nats.OrganizationMismatchException")]
public sealed class OrganizationMismatchException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="OrganizationMismatchException"/> class.
    /// </summary>
    public OrganizationMismatchException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OrganizationMismatchException"/> class with a message.
    /// </summary>
    /// <param name="message">The message.</param>
    public OrganizationMismatchException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OrganizationMismatchException"/> class with a message and the
    /// exception that caused it.
    /// </summary>
    /// <param name="message">The message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public OrganizationMismatchException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
