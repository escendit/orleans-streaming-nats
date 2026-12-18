// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using System.Globalization;
using Xunit;

/// <summary>
/// The names one test uses: its provider, its JetStream stream, and its subject prefix. They're derived from the
/// test's unique ID, so they're deterministic and differ between tests, which lets tests share one NATS server and
/// run in parallel.
/// </summary>
internal sealed class NatsTestNames
{
    private NatsTestNames(string id)
    {
        Provider = $"nats-{id}";
        Stream = $"T{id.ToUpperInvariant()}";
        SubjectPrefix = $"t{id}";
    }

    /// <summary>
    /// Gets the name of the stream provider. It is also the consumer prefix.
    /// </summary>
    /// <value>The provider name, for example <c>nats-1a2b3c4d</c>.</value>
    public string Provider { get; }

    /// <summary>
    /// Gets the name of the JetStream stream.
    /// </summary>
    /// <value>The stream name, for example <c>T1A2B3C4D</c>.</value>
    public string Stream { get; }

    /// <summary>
    /// Gets the subject prefix. The stream captures <c>{SubjectPrefix}.&gt;</c>.
    /// </summary>
    /// <value>The subject prefix, for example <c>t1a2b3c4d</c>.</value>
    public string SubjectPrefix { get; }

    /// <summary>
    /// Creates the names of the current test.
    /// </summary>
    /// <returns>The names.</returns>
    public static NatsTestNames ForCurrentTest()
    {
        var test = TestContext.Current.Test
            ?? throw new InvalidOperationException("The names can only be created while a test runs.");

        return new(Fnv1aOracle.Hash(test.UniqueID).ToString("x8", CultureInfo.InvariantCulture));
    }
}
