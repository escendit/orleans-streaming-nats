// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using NATS.Client.Core;

/// <summary>
/// A CloudEvent encoded as a NATS message in binary mode: the headers and the body, ready to publish.
/// </summary>
/// <param name="Headers">The headers: a <c>ce-</c> header per attribute, <c>Content-Type</c>, and
/// <c>Nats-Msg-Id</c>.</param>
/// <param name="Data">The body: the encoded event data, or empty if the event has no data.</param>
internal readonly record struct NatsCloudEventMessage(NatsHeaders Headers, ReadOnlyMemory<byte> Data);
