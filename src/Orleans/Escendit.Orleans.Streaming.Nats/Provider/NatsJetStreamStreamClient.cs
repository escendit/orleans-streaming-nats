// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

/// <summary>
/// Reads, creates, and updates JetStream streams with a JetStream context.
/// </summary>
internal sealed class NatsJetStreamStreamClient : INatsJetStreamStreamClient
{
    /// <summary>
    /// The JetStream API error code of a stream that doesn't exist.
    /// </summary>
    internal const int StreamNotFoundErrorCode = 10059;

    private readonly INatsJSContext _context;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsJetStreamStreamClient"/> class.
    /// </summary>
    /// <param name="context">The JetStream context.</param>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is <see langword="null"/>.</exception>
    public NatsJetStreamStreamClient(INatsJSContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        _context = context;
    }

    /// <inheritdoc />
    public async ValueTask<StreamConfig?> GetStreamConfigAsync(string streamName, CancellationToken cancellationToken)
    {
        try
        {
            var stream = await _context.GetStreamAsync(streamName, cancellationToken: cancellationToken);
            return stream.Info.Config;
        }
        catch (NatsJSApiException exception) when (exception.Error.ErrCode == StreamNotFoundErrorCode)
        {
            return null;
        }
    }

    /// <inheritdoc />
    public async ValueTask CreateStreamAsync(StreamConfig config, CancellationToken cancellationToken) =>
        await _context.CreateStreamAsync(config, cancellationToken);

    /// <inheritdoc />
    public async ValueTask UpdateStreamAsync(StreamConfig config, CancellationToken cancellationToken) =>
        await _context.UpdateStreamAsync(config, cancellationToken);
}
