// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using NATS.Client.Core;
using NATS.Client.JetStream;

/// <summary>
/// Publishes encoded messages with a JetStream context.
/// </summary>
/// <remarks>
/// The body is sent as it is, with <see cref="NatsRawSerializer{T}"/>. An error in the acknowledgement is returned in
/// the <see cref="NatsPublishAck"/>, not thrown; the queue adapter decides what it means. Transport failures, such as
/// no responders or a timeout, are thrown by the NATS client.
/// </remarks>
internal sealed class NatsJetStreamPublisher : INatsJetStreamPublisher
{
    private readonly INatsJSContext _context;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsJetStreamPublisher"/> class.
    /// </summary>
    /// <param name="context">The JetStream context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is <see langword="null"/>.</exception>
    public NatsJetStreamPublisher(INatsJSContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        _context = context;
    }

    /// <inheritdoc />
    public async ValueTask<NatsPublishAck> PublishAsync(
        string subject,
        ReadOnlyMemory<byte> data,
        NatsHeaders headers,
        CancellationToken cancellationToken)
    {
        var ack = await _context.PublishAsync(
            subject,
            data,
            NatsRawSerializer<ReadOnlyMemory<byte>>.Default,
            headers: headers,
            cancellationToken: cancellationToken);

        return new(ack.Stream, ack.Seq, ack.Duplicate, ack.Error?.Code, ack.Error?.Description);
    }
}
