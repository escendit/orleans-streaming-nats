// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;

using CloudNative.CloudEvents;
using global::Orleans.Streams;

/// <summary>
/// An event a consumer received.
/// </summary>
/// <param name="Consumer">The primary key of the consumer grain.</param>
/// <param name="CloudEvent">The event.</param>
/// <param name="ActivationId">The activation that received the event.</param>
/// <param name="Silo">The silo the activation runs on.</param>
/// <param name="Token">The sequence token Orleans delivered the event with, if the consumer records it. Each JetStream
/// delivery of a message gets its own token, while Orleans retries a delivery with the same one.</param>
public sealed record ReceivedEvent(
    string Consumer,
    CloudEvent CloudEvent,
    string ActivationId,
    string Silo,
    StreamSequenceToken? Token = null);
