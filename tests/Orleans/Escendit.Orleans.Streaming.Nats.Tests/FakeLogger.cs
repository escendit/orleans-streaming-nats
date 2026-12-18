// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests;

using System.Globalization;
using Microsoft.Extensions.Logging;
using Xunit;

/// <summary>
/// An in-memory <see cref="ILogger{TCategoryName}"/> that records every entry.
/// </summary>
/// <typeparam name="T">The logger category.</typeparam>
internal sealed class FakeLogger<T> : ILogger<T>
{
    private readonly List<LogEntry> _entries = [];

    /// <summary>
    /// Gets the recorded entries, in order.
    /// </summary>
    /// <value>The entries.</value>
    public IReadOnlyList<LogEntry> Entries => _entries;

    /// <inheritdoc />
    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    /// <inheritdoc />
    public bool IsEnabled(LogLevel logLevel) => true;

    /// <inheritdoc />
    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        ArgumentNullException.ThrowIfNull(formatter);

        var properties = state as IReadOnlyList<KeyValuePair<string, object?>> ?? [];
        _entries.Add(new(
            logLevel,
            eventId,
            formatter(state, exception),
            properties.ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal),
            exception));
    }

    /// <summary>
    /// A recorded log entry.
    /// </summary>
    /// <param name="Level">The level.</param>
    /// <param name="EventId">The event ID.</param>
    /// <param name="Message">The formatted message.</param>
    /// <param name="Properties">The structured properties, by name.</param>
    /// <param name="Exception">The exception, or <see langword="null"/>.</param>
    internal sealed record LogEntry(
        LogLevel Level,
        EventId EventId,
        string Message,
        IReadOnlyDictionary<string, object?> Properties,
        Exception? Exception)
    {
        /// <summary>
        /// Asserts that neither the message nor any property of the entry contains any of the values.
        /// </summary>
        /// <param name="values">The values that must not be logged.</param>
        public void AssertNotLogged(params string[] values)
        {
            var logged = string.Join(
                '\n',
                Properties.Values.Select(value => Convert.ToString(value, CultureInfo.InvariantCulture)).Append(Message));
            foreach (var value in values)
            {
                Assert.DoesNotContain(value, logged, StringComparison.Ordinal);
            }
        }
    }
}
