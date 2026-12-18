// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using NATS.Client.Core;

/// <summary>
/// A message fetched from a JetStream consumer.
/// </summary>
/// <param name="Subject">The subject. It holds the organization and the aggregate ID, so it is never logged.</param>
/// <param name="Headers">The headers, or <see langword="null"/> if the message has none.</param>
/// <param name="Data">The body.</param>
/// <param name="StreamSequence">The stream sequence of the message.</param>
/// <param name="NumDelivered">The number of times the server has delivered the message, this delivery included.</param>
/// <param name="Acknowledger">Acknowledges this delivery.</param>
internal sealed record NatsReceivedMessage(
    string Subject,
    NatsHeaders? Headers,
    ReadOnlyMemory<byte> Data,
    ulong StreamSequence,
    ulong NumDelivered,
    INatsMessageAcknowledger Acknowledger);
