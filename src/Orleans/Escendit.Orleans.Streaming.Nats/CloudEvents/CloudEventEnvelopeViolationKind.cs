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
    /// The attribute is set, but to an empty or whitespace-only string.
    /// </summary>
    Empty,

    /// <summary>
    /// The attribute is set, but not to the expected type; for example, an integer <c>partitionkey</c>.
    /// </summary>
    WrongType,

    /// <summary>
    /// The attribute is a non-blank string, but not in the format the attribute requires; for example, a
    /// <c>traceparent</c> that isn't a W3C Trace Context <c>traceparent</c>.
    /// </summary>
    InvalidFormat,
}
