// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// The JetStream acknowledgement of a published message.
/// </summary>
/// <param name="Stream">The stream that stored the message, or <see langword="null"/> if the server didn't say.</param>
/// <param name="Sequence">The stream sequence of the message.</param>
/// <param name="Duplicate"><see langword="true"/> if the stream already had a message with this
/// <c>Nats-Msg-Id</c> and dropped this one.</param>
/// <param name="ErrorCode">The JetStream error code, or <see langword="null"/> if the message was stored.</param>
/// <param name="ErrorDescription">The JetStream error description, or <see langword="null"/>.</param>
internal readonly record struct NatsPublishAck(
    string? Stream,
    ulong Sequence,
    bool Duplicate,
    int? ErrorCode = null,
    string? ErrorDescription = null);
