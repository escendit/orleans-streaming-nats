// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// Why the queue adapter rejected an event before publishing it.
/// </summary>
internal enum PublishRejectionReason
{
    /// <summary>
    /// The item isn't a CloudEvent.
    /// </summary>
    NotACloudEvent,

    /// <summary>
    /// The CloudEvent envelope is invalid.
    /// </summary>
    Envelope,

    /// <summary>
    /// The CloudEvent's organization isn't the organization of the stream.
    /// </summary>
    Organization,

    /// <summary>
    /// The CloudEvent maps to another stream, or can't be mapped to a stream.
    /// </summary>
    Mapping,

    /// <summary>
    /// The CloudEvent's attributes don't make a valid NATS subject.
    /// </summary>
    Subject,
}
