// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Conventions;
using NATS.Client.JetStream.Models;

/// <summary>
/// Creates the configuration of the durable JetStream consumer of a partition.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item><description>The name is <see cref="NatsConsumerName"/>, and the filter subject is
/// <see cref="NatsConsumerFilter"/>.</description></item>
/// <item><description>Every message is acked explicitly, and delivery starts at the beginning of the
/// stream.</description></item>
/// <item><description><see cref="NatsStreamOptions.MaxAckPending"/> and <see cref="NatsStreamOptions.BackOff"/>
/// come from the options.</description></item>
/// <item><description>The server doesn't limit the deliveries (<c>MaxDeliver</c> is <c>-1</c>): the receiver enforces
/// <see cref="NatsStreamOptions.MaxDeliver"/> and moves the message to the dead-letter stream. If that fails, the
/// server delivers the message again, with the last back-off entry, instead of dropping it.</description></item>
/// <item><description>The ack wait is <see cref="NatsStreamOptions.AckWait"/> without a back-off, and the first
/// back-off entry with one, because that's what the server applies.</description></item>
/// </list>
/// </remarks>
internal static class NatsConsumerConfigFactory
{
    /// <summary>
    /// The <c>MaxDeliver</c> of a consumer whose deliveries the server doesn't limit.
    /// </summary>
    private const int UnlimitedDeliveries = -1;

    /// <summary>
    /// Creates the configuration of the durable consumer of a partition.
    /// </summary>
    /// <param name="options">The provider options, already validated.</param>
    /// <param name="partition">The partition. Must not be negative.</param>
    /// <returns>The consumer configuration.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="partition"/> is negative.</exception>
    public static ConsumerConfig Create(NatsStreamOptions options, int partition)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegative(partition);

        var name = NatsConsumerName.Create(options.ConsumerPrefix, partition);
        var hasBackOff = options.BackOff.Count > 0;

        return new ConsumerConfig(name)
        {
            Name = name,
            DurableName = name,
            FilterSubject = NatsConsumerFilter.Create(options.SubjectPrefix, partition, options.AdditionalFilter),
            AckPolicy = ConsumerConfigAckPolicy.Explicit,
            DeliverPolicy = ConsumerConfigDeliverPolicy.All,
            MaxDeliver = UnlimitedDeliveries,
            MaxAckPending = options.MaxAckPending,
            Backoff = hasBackOff ? [.. options.BackOff] : null,
            AckWait = hasBackOff ? options.BackOff[0] : options.AckWait,
        };
    }
}
