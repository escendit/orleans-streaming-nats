// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

/// <summary>
/// Creates and reads the JetStream stream of one test. The provider doesn't provision streams yet, so the tests
/// create the stream before the silos start.
/// </summary>
internal static class NatsTestStream
{
    /// <summary>
    /// Creates the stream of a test: in memory, capturing <c>{SubjectPrefix}.&gt;</c>.
    /// </summary>
    /// <param name="jetStream">The JetStream context.</param>
    /// <param name="names">The names of the test.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>A task that completes when the stream exists.</returns>
    public static async Task CreateAsync(INatsJSContext jetStream, NatsTestNames names, CancellationToken cancellationToken) =>
        await jetStream.CreateStreamAsync(
            new StreamConfig(names.Stream, [$"{names.SubjectPrefix}.>"])
            {
                Storage = StreamConfigStorage.Memory,
                DuplicateWindow = TimeSpan.FromMinutes(2),
            },
            cancellationToken);

    /// <summary>
    /// Gets the state of the stream of a test.
    /// </summary>
    /// <param name="jetStream">The JetStream context.</param>
    /// <param name="names">The names of the test.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>The state.</returns>
    public static async Task<StreamState> GetStateAsync(INatsJSContext jetStream, NatsTestNames names, CancellationToken cancellationToken)
    {
        var stream = await jetStream.GetStreamAsync(names.Stream, cancellationToken: cancellationToken);
        return stream.Info.State;
    }

    /// <summary>
    /// Reads the first messages of the stream of a test, in stream order, with an ordered consumer.
    /// </summary>
    /// <param name="jetStream">The JetStream context.</param>
    /// <param name="names">The names of the test.</param>
    /// <param name="count">The number of messages to read. The stream must hold at least that many.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The messages.</returns>
    public static async Task<IReadOnlyList<INatsJSMsg<byte[]>>> ReadAsync(
        INatsJSContext jetStream,
        NatsTestNames names,
        int count,
        CancellationToken cancellationToken)
    {
        var consumer = await jetStream.CreateOrderedConsumerAsync(names.Stream, cancellationToken: cancellationToken);
        var messages = new List<INatsJSMsg<byte[]>>(count);
        await foreach (var message in consumer.ConsumeAsync<byte[]>(cancellationToken: cancellationToken))
        {
            messages.Add(message);
            if (messages.Count == count)
            {
                break;
            }
        }

        return messages;
    }
}
