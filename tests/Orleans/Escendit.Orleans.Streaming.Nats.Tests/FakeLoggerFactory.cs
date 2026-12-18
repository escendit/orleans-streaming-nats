// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

/// <summary>
/// An <see cref="ILoggerFactory"/> that hands out the <see cref="FakeLogger{T}"/>s added to it, by category, and a
/// <see cref="NullLogger"/> for any other category.
/// </summary>
internal sealed class FakeLoggerFactory : ILoggerFactory
{
    private readonly Dictionary<string, ILogger> _loggers = new(StringComparer.Ordinal);

    /// <summary>
    /// Adds the logger of the category of <typeparamref name="T"/>.
    /// </summary>
    /// <typeparam name="T">The type whose category the logger is for.</typeparam>
    /// <param name="logger">The logger.</param>
    /// <returns>This factory.</returns>
    public FakeLoggerFactory Add<T>(FakeLogger<T> logger)
    {
        _loggers[typeof(T).FullName!] = logger;
        return this;
    }

    /// <inheritdoc />
    public ILogger CreateLogger(string categoryName) =>
        _loggers.TryGetValue(categoryName, out var logger) ? logger : NullLogger.Instance;

    /// <inheritdoc />
    /// <exception cref="NotSupportedException">Always: the fake has no providers.</exception>
    public void AddProvider(ILoggerProvider provider) =>
        throw new NotSupportedException("The fake logger factory has no providers.");

    /// <inheritdoc />
    public void Dispose()
    {
        // Nothing to release.
    }
}
