// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using NATS.Client.Core;

/// <summary>
/// Records the errors (<c>-ERR</c>) the NATS server sends to connections, such as permission violations. A permission
/// violation doesn't fail the request that caused it, so the tests look for it here.
/// </summary>
internal sealed class NatsServerErrors
{
    private readonly Lock _lock = new();
    private readonly List<string> _errors = [];
    private readonly List<(Func<string, bool> Match, TaskCompletionSource<string> Found)> _waiters = [];

    /// <summary>
    /// Gets the errors recorded so far.
    /// </summary>
    /// <value>The error messages, in the order they arrived.</value>
    public IReadOnlyList<string> All
    {
        get
        {
            lock (_lock)
            {
                return [.. _errors];
            }
        }
    }

    /// <summary>
    /// Records the server errors of a connection.
    /// </summary>
    /// <typeparam name="TConnection">The type of the connection.</typeparam>
    /// <param name="connection">The connection.</param>
    /// <returns><paramref name="connection"/>, for chaining.</returns>
    public TConnection Attach<TConnection>(TConnection connection)
        where TConnection : INatsConnection
    {
        ArgumentNullException.ThrowIfNull(connection);

        connection.ServerError += (_, args) =>
        {
            Add(args.Error);
            return default;
        };

        return connection;
    }

    /// <summary>
    /// Waits for an error that contains a text.
    /// </summary>
    /// <param name="text">The text, for example <c>Permissions Violation</c>.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The error.</returns>
    public Task<string> WaitForAsync(string text, CancellationToken cancellationToken)
    {
        bool Match(string error) => error.Contains(text, StringComparison.Ordinal);

        lock (_lock)
        {
            var found = _errors.FirstOrDefault(Match);
            if (found is not null)
            {
                return Task.FromResult(found);
            }

            var waiter = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Add((Match, waiter));
            return waiter.Task.WaitAsync(cancellationToken);
        }
    }

    private void Add(string error)
    {
        lock (_lock)
        {
            _errors.Add(error);
            foreach (var waiter in _waiters.Where(waiter => waiter.Match(error)).ToList())
            {
                _waiters.Remove(waiter);
                waiter.Found.TrySetResult(error);
            }
        }
    }
}
