// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;
using NATS.Client.JetStream.Models;

/// <summary>
/// An in-memory <see cref="INatsJetStreamStreamClient"/>: holds stream configurations by name, and records every
/// create and update.
/// </summary>
internal sealed class FakeNatsJetStreamStreamClient : INatsJetStreamStreamClient
{
    private readonly Dictionary<string, StreamConfig> _streams = new(StringComparer.Ordinal);
    private readonly List<StreamConfig> _created = [];
    private readonly List<StreamConfig> _updated = [];
    private readonly List<CancellationToken> _tokens = [];

    /// <summary>
    /// Gets the streams, by name.
    /// </summary>
    /// <value>The stream configurations.</value>
    public IReadOnlyDictionary<string, StreamConfig> Streams => _streams;

    /// <summary>
    /// Gets the configurations of the created streams, in order.
    /// </summary>
    /// <value>The configurations.</value>
    public IReadOnlyList<StreamConfig> Created => _created;

    /// <summary>
    /// Gets the configurations of the updated streams, in order.
    /// </summary>
    /// <value>The configurations.</value>
    public IReadOnlyList<StreamConfig> Updated => _updated;

    /// <summary>
    /// Gets the cancellation tokens of every call, in order.
    /// </summary>
    /// <value>The tokens.</value>
    public IReadOnlyList<CancellationToken> Tokens => _tokens;

    /// <summary>
    /// Gets or sets the exception every call throws, or <see langword="null"/> for none.
    /// </summary>
    /// <value>The exception.</value>
    public Exception? Exception { get; set; }

    /// <summary>
    /// Gets or sets the exception every create and update throws, or <see langword="null"/> for none. Reads still
    /// succeed.
    /// </summary>
    /// <value>The exception.</value>
    public Exception? WriteException { get; set; }

    /// <summary>
    /// Gets or sets an action that runs once, at the start of the next create or update, as if another writer changed
    /// the stream first.
    /// </summary>
    /// <value>The action, or <see langword="null"/> for none.</value>
    public Action? BeforeNextWrite { get; set; }

    /// <summary>
    /// Gets or sets an action that runs after every successful update, as if another writer overwrote the stream.
    /// </summary>
    /// <value>The action, or <see langword="null"/> for none.</value>
    public Action? AfterUpdate { get; set; }

    /// <summary>
    /// Adds a stream, as if an operator had created it.
    /// </summary>
    /// <param name="config">The configuration of the stream.</param>
    public void Add(StreamConfig config) => _streams[config.Name!] = config;

    /// <summary>
    /// Removes a stream, as if an operator had deleted it.
    /// </summary>
    /// <param name="streamName">The stream name.</param>
    public void Remove(string streamName) => _streams.Remove(streamName);

    /// <inheritdoc />
    public ValueTask<StreamConfig?> GetStreamConfigAsync(string streamName, CancellationToken cancellationToken)
    {
        Record(cancellationToken);
        return ValueTask.FromResult(_streams.GetValueOrDefault(streamName));
    }

    /// <inheritdoc />
    public ValueTask CreateStreamAsync(StreamConfig config, CancellationToken cancellationToken)
    {
        RecordWrite(cancellationToken);
        if (_streams.ContainsKey(config.Name!))
        {
            throw new InvalidOperationException($"Stream '{config.Name}' already exists.");
        }

        _created.Add(config);
        _streams[config.Name!] = config;
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask UpdateStreamAsync(StreamConfig config, CancellationToken cancellationToken)
    {
        RecordWrite(cancellationToken);
        if (!_streams.ContainsKey(config.Name!))
        {
            throw new InvalidOperationException($"Stream '{config.Name}' doesn't exist.");
        }

        _updated.Add(config);
        _streams[config.Name!] = config;
        AfterUpdate?.Invoke();
        return ValueTask.CompletedTask;
    }

    private void RecordWrite(CancellationToken cancellationToken)
    {
        Record(cancellationToken);
        if (WriteException is not null)
        {
            throw WriteException;
        }

        var beforeWrite = BeforeNextWrite;
        BeforeNextWrite = null;
        beforeWrite?.Invoke();
    }

    private void Record(CancellationToken cancellationToken)
    {
        _tokens.Add(cancellationToken);
        if (Exception is not null)
        {
            throw Exception;
        }
    }
}
