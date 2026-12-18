// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// What is wrong with a CloudEvent attribute that the envelope requires.
/// </summary>
internal enum CloudEventEnvelopeViolationKind
{
    /// <summary>
    /// The attribute is not set.
    /// </summary>
    Missing,

    /// <summary>
    /// The attribute is set, but empty: an empty or whitespace-only string, or an empty URI.
    /// </summary>
    Empty,

    /// <summary>
    /// The attribute is set, but not to the expected type; for example, an integer <c>partitionkey</c>.
    /// </summary>
    WrongType,
}
