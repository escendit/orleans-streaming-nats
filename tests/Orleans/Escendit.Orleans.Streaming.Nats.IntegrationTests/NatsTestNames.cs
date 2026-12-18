// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using System.Globalization;
using Escendit.Orleans.Streaming.Nats.IntegrationTests.TestGrains;
using Xunit;

/// <summary>
/// The names one test uses: its provider, its JetStream streams, and their subject prefixes. They're derived from the
/// test's unique ID, so they're deterministic and differ between tests, which lets tests share one NATS server and
/// run in parallel.
/// </summary>
internal sealed class NatsTestNames
{
    private NatsTestNames(string id)
        : this($"nats-{id}", $"T{id.ToUpperInvariant()}", $"t{id}", $"T{id.ToUpperInvariant()}_DLQ", $"dlq.t{id}")
    {
    }

    private NatsTestNames(
        string provider,
        string stream,
        string subjectPrefix,
        string deadLetterStream,
        string deadLetterSubjectPrefix)
    {
        Provider = provider;
        Stream = stream;
        SubjectPrefix = subjectPrefix;
        DeadLetterStream = deadLetterStream;
        DeadLetterSubjectPrefix = deadLetterSubjectPrefix;
    }

    /// <summary>
    /// Gets the provider's default names, with the provider <c>nats</c>: the streams <c>EVENTS</c> and
    /// <c>EVENTS_DLQ</c>, and the subject prefixes <c>events</c> and <c>dlq.events</c>. Only a test with its own NATS
    /// server may use them, because they're the same for every test.
    /// </summary>
    /// <value>The default names.</value>
    public static NatsTestNames Defaults { get; } = new("nats", "EVENTS", "events", "EVENTS_DLQ", "dlq.events");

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
    /// Gets the name of the dead-letter JetStream stream.
    /// </summary>
    /// <value>The stream name, for example <c>T1A2B3C4D_DLQ</c>.</value>
    public string DeadLetterStream { get; }

    /// <summary>
    /// Gets the dead-letter subject prefix. The dead-letter stream captures <c>{DeadLetterSubjectPrefix}.&gt;</c>.
    /// </summary>
    /// <value>The subject prefix, for example <c>dlq.t1a2b3c4d</c>.</value>
    public string DeadLetterSubjectPrefix { get; }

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

    /// <summary>
    /// Gets the subject the provider stores an event on: <c>{prefix}.{partition}.{organization}.{event type}.{subject}</c>,
    /// where the partition is computed with <see cref="Fnv1aOracle"/>.
    /// </summary>
    /// <param name="testEvent">The event.</param>
    /// <param name="partitionCount">The number of partitions; the provider's default is 32.</param>
    /// <returns>The subject.</returns>
    public string SubjectOf(TestEvent testEvent, int partitionCount = 32)
    {
        ArgumentNullException.ThrowIfNull(testEvent);

        return string.Create(
            CultureInfo.InvariantCulture,
            $"{SubjectPrefix}.{Fnv1aOracle.Partition(testEvent.PartitionKey, partitionCount)}.{testEvent.Organization}.{testEvent.StreamNamespace}.{testEvent.Subject}");
    }
}
