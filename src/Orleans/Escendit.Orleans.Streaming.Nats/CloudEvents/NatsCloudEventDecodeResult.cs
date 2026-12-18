// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using System.Diagnostics.CodeAnalysis;
using CloudNative.CloudEvents;

/// <summary>
/// The result of <see cref="NatsCloudEventFormatter.Decode(NATS.Client.Core.NatsHeaders?, ReadOnlyMemory{byte})"/>:
/// the CloudEvent, or why the message can't be decoded.
/// </summary>
internal sealed class NatsCloudEventDecodeResult
{
    private NatsCloudEventDecodeResult(CloudEvent? cloudEvent, NatsCloudEventDecodeFailure? failure)
    {
        CloudEvent = cloudEvent;
        Failure = failure;
    }

    /// <summary>
    /// Gets a value indicating whether the message was decoded.
    /// </summary>
    /// <value><see langword="true"/> if <see cref="CloudEvent"/> is set; <see langword="false"/> if
    /// <see cref="Failure"/> is set.</value>
    [MemberNotNullWhen(true, nameof(CloudEvent))]
    [MemberNotNullWhen(false, nameof(Failure))]
    public bool IsSuccess => CloudEvent is not null;

    /// <summary>
    /// Gets the decoded CloudEvent.
    /// </summary>
    /// <value>The CloudEvent, or <see langword="null"/> if the message can't be decoded.</value>
    public CloudEvent? CloudEvent { get; }

    /// <summary>
    /// Gets why the message can't be decoded.
    /// </summary>
    /// <value>The failure, or <see langword="null"/> if the message was decoded.</value>
    public NatsCloudEventDecodeFailure? Failure { get; }

    /// <summary>
    /// Creates the result of a decoded message.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <returns>The result.</returns>
    internal static NatsCloudEventDecodeResult Success(CloudEvent cloudEvent) => new(cloudEvent, null);

    /// <summary>
    /// Creates the result of a message that can't be decoded.
    /// </summary>
    /// <param name="kind">Why the message can't be decoded.</param>
    /// <param name="name">The header or attribute name, if the failure is about one.</param>
    /// <returns>The result.</returns>
    internal static NatsCloudEventDecodeResult Failed(NatsCloudEventDecodeFailureKind kind, string? name = null) =>
        new(null, new NatsCloudEventDecodeFailure(kind, name));
}
