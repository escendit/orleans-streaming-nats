// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using System.Globalization;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Escendit.Orleans.Streaming.Nats.Mapping;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Runtime;
using global::Orleans.Streams;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsPartitionQueueMapper"/>.
/// </summary>
public class NatsPartitionQueueMapperTests
{
    private const string ProviderName = "nats";

    /// <summary>
    /// Gets events with the default partition key <c>{organization}/{domain}/{entity}/{aggregate-id}</c>, with a
    /// partition count.
    /// </summary>
    /// <returns>The type, organization, subject, partition key, and partition count of each event.</returns>
    public static TheoryData<string, string, string, string, int> EventsWithDefaultPartitionKey() => new()
    {
        { "com.escendit.sales.order.placed.v1", "org-01", "order-12345", "org-01/sales/order/order-12345", 32 },
        { "com.escendit.sales.order.paid.v2", "org-01", "order-12345", "org-01/sales/order/order-12345", 7 },
        { "com.escendit.sales.order.placed.v1", "org-02", "order-1", "org-02/sales/order/order-1", 32 },
        { "com.escendit.billing.invoice.issued.v1", "org-01", "inv-9", "org-01/billing/invoice/inv-9", 32 },
        { "com.escendit.billing.invoice.issued.v1", "org-01", "inv/9", "org-01/billing/invoice/inv/9", 1024 },
        { "com.escendit.crm.kunde.angelegt.v3", "örg", "kunde-ä", "örg/crm/kunde/kunde-ä", 32 },
        { "com.escendit.sales.order.placed.v1", "org-01", "order-12345", "org-01/sales/order/order-12345", 1 },
    };

    /// <summary>
    /// Gets stream identifiers that don't follow the convention: the namespace isn't
    /// <c>{domain}.{entity}.{event}.v{major}</c>, or the key isn't <c>{organization}/{aggregate-id}</c>.
    /// </summary>
    /// <returns>The namespaces and keys.</returns>
    public static TheoryData<string, string> StreamIdsNotFollowingConvention() => new()
    {
        { "sales.order.placed", "org-01/order-12345" },
        { "com.escendit.sales.order.placed.v1", "org-01/order-12345" },
        { "sales.order.placed.v01", "org-01/order-12345" },
        { "sales..placed.v1", "org-01/order-12345" },
        { string.Empty, "org-01/order-12345" },
        { "sales.order.placed.v1", "org-01" },
        { "sales.order.placed.v1", "/order-12345" },
        { "sales.order.placed.v1", "org-01/" },
        { "sales.order.placed.v1", string.Empty },
    };

    /// <summary>
    /// For each event, the queue of its stream is the partition in its NATS subject.
    /// </summary>
    /// <param name="type">The CloudEvent type.</param>
    /// <param name="organization">The organization.</param>
    /// <param name="subject">The CloudEvent subject (the aggregate ID).</param>
    /// <param name="partitionKey">The default partition key of the event.</param>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [MemberData(nameof(EventsWithDefaultPartitionKey))]
    public void QueueForStreamEqualsPartitionInSubject(
        string type,
        string organization,
        string subject,
        string partitionKey,
        int partitionCount)
    {
        var cloudEvent = CreateEvent(type, organization, subject, partitionKey);
        var natsSubject = new NatsSubjectBuilder(partitionCount: partitionCount).Build(cloudEvent);
        var streamId = new DefaultCloudEventStreamIdMapper().GetStreamId(cloudEvent);
        var mapper = new NatsPartitionQueueMapper(ProviderName, partitionCount);

        var queue = mapper.GetQueueForStream(streamId);

        var partitionInSubject = natsSubject.Split('.')[1];
        Assert.Equal(partitionInSubject, queue.GetNumericId().ToString(CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// The specification's example stream maps to queue 6, the partition in the specification's subject
    /// <c>events.6.org-01.sales.order.placed.v1.order-12345</c>.
    /// </summary>
    [Fact]
    public void SpecExampleMapsToQueueSix()
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);

        var queue = mapper.GetQueueForStream(StreamId.Create("sales.order.placed.v1", "org-01/order-12345"));

        Assert.Equal(6u, queue.GetNumericId());
    }

    /// <summary>
    /// The <c>placed</c> and <c>paid</c> streams of one aggregate share a queue.
    /// </summary>
    [Fact]
    public void EventTypesOfOneAggregateShareQueue()
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);

        var placed = mapper.GetQueueForStream(StreamId.Create("sales.order.placed.v1", "org-01/order-12345"));
        var paid = mapper.GetQueueForStream(StreamId.Create("sales.order.paid.v1", "org-01/order-12345"));

        Assert.Equal(placed, paid);
    }

    /// <summary>
    /// There are exactly as many queues as partitions, one for each partition.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(32)]
    [InlineData(1024)]
    public void GetAllQueuesReturnsExactlyPartitionCountQueues(int partitionCount)
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, partitionCount);

        var queues = mapper.GetAllQueues().ToList();

        Assert.Equal(partitionCount, queues.Count);
        Assert.Equal(
            Enumerable.Range(0, partitionCount).Select(partition => (uint)partition),
            queues.Select(queue => queue.GetNumericId()).Order());
    }

    /// <summary>
    /// The queue of a stream is one of the queues of the mapper.
    /// </summary>
    [Fact]
    public void QueueForStreamIsOneOfAllQueues()
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);

        var queue = mapper.GetQueueForStream(StreamId.Create("sales.order.placed.v1", "org-01/order-12345"));

        Assert.Contains(queue, mapper.GetAllQueues());
    }

    /// <summary>
    /// Queue names start with the provider name.
    /// </summary>
    [Fact]
    public void QueueNamesUseProviderName()
    {
        var mapper = new NatsPartitionQueueMapper("my-provider", 4);

        Assert.All(mapper.GetAllQueues(), queue => Assert.Equal("my-provider", queue.GetStringNamePrefix()));
    }

    /// <summary>
    /// A stream that doesn't follow the convention has no queue.
    /// </summary>
    /// <param name="streamNamespace">The stream namespace.</param>
    /// <param name="key">The stream key.</param>
    [Theory]
    [MemberData(nameof(StreamIdsNotFollowingConvention))]
    public void RejectsStreamIdNotFollowingConvention(string streamNamespace, string key)
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);

        var exception = Assert.Throws<ArgumentException>(
            () => mapper.GetQueueForStream(StreamId.Create(streamNamespace, key)));

        Assert.Equal("streamId", exception.ParamName);
    }

    /// <summary>
    /// A stream without a namespace has no queue.
    /// </summary>
    [Fact]
    public void RejectsStreamIdWithoutNamespace()
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);

        var exception = Assert.Throws<ArgumentException>(
            () => mapper.GetQueueForStream(StreamId.Create(null!, "org-01/order-12345")));

        Assert.Equal("streamId", exception.ParamName);
    }

    /// <summary>
    /// Dividing the ring into as many equal ranges as there are partitions gives every range exactly one queue, so
    /// the consistent-ring balancer spreads the queues evenly.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(32)]
    [InlineData(1024)]
    public void EqualRingRangesHoldOneQueueEach(int partitionCount)
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, partitionCount);
        var ranges = Enumerable.Range(0, partitionCount).Select(i => RingRange.Part(i, partitionCount)).ToList();

        var queuesPerRange = ranges.Select(range => mapper.GetQueuesForRange(range).ToList()).ToList();

        Assert.All(queuesPerRange, queues => Assert.Single(queues));
        Assert.Equal(
            mapper.GetAllQueues().Order(),
            queuesPerRange.Select(queues => queues[0]).Order());
    }

    /// <summary>
    /// The full ring holds every queue.
    /// </summary>
    [Fact]
    public void FullRingRangeHoldsEveryQueue()
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);

        var queues = mapper.GetQueuesForRange(RingRange.Part(0, 1));

        Assert.Equal(mapper.GetAllQueues().Order(), queues.Order());
    }

    /// <summary>
    /// The partition of each queue is its numeric ID.
    /// </summary>
    [Fact]
    public void PartitionOfQueueIsItsNumericId()
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);

        Assert.All(
            mapper.GetAllQueues(),
            queue => Assert.Equal((int)queue.GetNumericId(), mapper.GetPartition(queue)));
    }

    /// <summary>
    /// A queue of another provider, or outside the partitions, has no partition.
    /// </summary>
    /// <param name="queueNamePrefix">The queue name prefix.</param>
    /// <param name="queueNumber">The queue number.</param>
    [Theory]
    [InlineData("other", 0u)]
    [InlineData(ProviderName, 32u)]
    public void RejectsPartitionOfForeignQueue(string queueNamePrefix, uint queueNumber)
    {
        var mapper = new NatsPartitionQueueMapper(ProviderName, 32);
        var queue = QueueId.GetQueueId(queueNamePrefix, queueNumber, 0);

        var exception = Assert.Throws<ArgumentException>(() => mapper.GetPartition(queue));

        Assert.Equal("queueId", exception.ParamName);
    }

    /// <summary>
    /// A partition count below 1 is rejected.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void RejectsPartitionCountBelowOne(int partitionCount)
    {
        var exception = Assert.Throws<ArgumentOutOfRangeException>(
            () => new NatsPartitionQueueMapper(ProviderName, partitionCount));

        Assert.Equal("partitionCount", exception.ParamName);
    }

    /// <summary>
    /// A missing or empty queue name prefix is rejected.
    /// </summary>
    [Fact]
    public void RejectsMissingQueueNamePrefix()
    {
        Assert.Equal(
            "queueNamePrefix",
            Assert.Throws<ArgumentNullException>(() => new NatsPartitionQueueMapper(null!, 32)).ParamName);
        Assert.Equal(
            "queueNamePrefix",
            Assert.Throws<ArgumentException>(() => new NatsPartitionQueueMapper(string.Empty, 32)).ParamName);
    }

    private static CloudEvent CreateEvent(string type, string organization, string subject, string partitionKey)
    {
        var cloudEvent = new CloudEvent(CloudEventAttributes.KnownExtensions)
        {
            Id = "0b8a2a8e-5d5f-4b44-9d2d-6f0c1b6c2f6e",
            Source = new Uri("urn:escendit:sales", UriKind.Absolute),
            Type = type,
            Subject = subject,
        };
        cloudEvent[CloudEventAttributes.Organization] = organization;
        cloudEvent[CloudEventAttributes.PartitionKey] = partitionKey;
        return cloudEvent;
    }

    /// <summary>
    /// A part of the ring: the hashes in <c>[start, end)</c>, where the last part ends at <c>2^32</c>.
    /// </summary>
    private sealed class RingRange : IRingRange
    {
        private const ulong RingSize = 1UL << 32;

        private readonly ulong _start;
        private readonly ulong _end;

        private RingRange(ulong start, ulong end)
        {
            _start = start;
            _end = end;
        }

        /// <summary>
        /// Creates part <paramref name="index"/> of <paramref name="count"/> equal parts of the ring.
        /// </summary>
        /// <param name="index">The index of the part.</param>
        /// <param name="count">The number of parts.</param>
        /// <returns>The part.</returns>
        public static RingRange Part(int index, int count) =>
            new((ulong)index * RingSize / (ulong)count, (ulong)(index + 1) * RingSize / (ulong)count);

        /// <inheritdoc />
        public bool InRange(uint value) => value >= _start && value < _end;
    }
}
