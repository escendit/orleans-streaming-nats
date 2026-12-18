// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using NATS.Client.JetStream.Models;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsConsumerConfigFactory"/>.
/// </summary>
public class NatsConsumerConfigFactoryTests
{
    /// <summary>
    /// Without a consumer prefix, the durable consumer is named after the partition alone.
    /// </summary>
    [Fact]
    public void ConsumerNameHasNoPrefixWhenConsumerPrefixIsEmpty()
    {
        var config = NatsConsumerConfigFactory.Create(new NatsStreamOptions(), 6);

        Assert.Equal("6", config.Name);
        Assert.Equal("6", config.DurableName);
    }

    /// <summary>
    /// With a consumer prefix, the durable consumer is named <c>{ConsumerPrefix}-{partition}</c>.
    /// </summary>
    [Fact]
    public void ConsumerNameIsPrefixDashPartitionWhenConsumerPrefixIsSet()
    {
        var options = new NatsStreamOptions { ConsumerPrefix = "domain-server" };

        var config = NatsConsumerConfigFactory.Create(options, 6);

        Assert.Equal("domain-server-6", config.Name);
        Assert.Equal("domain-server-6", config.DurableName);
    }

    /// <summary>
    /// Without an additional filter, the consumer takes every subject of its partition.
    /// </summary>
    [Fact]
    public void FilterSubjectIsPartitionWildcardWithoutAdditionalFilter()
    {
        var config = NatsConsumerConfigFactory.Create(new NatsStreamOptions(), 6);

        Assert.Equal("events.6.>", config.FilterSubject);
    }

    /// <summary>
    /// The additional filter narrows the filter subject under the partition.
    /// </summary>
    [Fact]
    public void FilterSubjectIncludesAdditionalFilter()
    {
        var options = new NatsStreamOptions { SubjectPrefix = "acme.events", AdditionalFilter = "org-01.>" };

        var config = NatsConsumerConfigFactory.Create(options, 6);

        Assert.Equal("acme.events.6.org-01.>", config.FilterSubject);
    }

    /// <summary>
    /// Every message is acked explicitly, delivery starts at the beginning of the stream, and the ack-pending limit
    /// comes from the options.
    /// </summary>
    [Fact]
    public void AckPolicyIsExplicitAndLimitsComeFromOptions()
    {
        var options = new NatsStreamOptions { MaxDeliver = 4, MaxAckPending = 250 };

        var config = NatsConsumerConfigFactory.Create(options, 6);

        Assert.Equal(ConsumerConfigAckPolicy.Explicit, config.AckPolicy);
        Assert.Equal(ConsumerConfigDeliverPolicy.All, config.DeliverPolicy);
        Assert.Equal(250, config.MaxAckPending);
    }

    /// <summary>
    /// The server doesn't limit the deliveries: the provider enforces <see cref="NatsStreamOptions.MaxDeliver"/>, so a
    /// message whose dead-letter publish failed is delivered again instead of being dropped by the server.
    /// </summary>
    /// <param name="maxDeliver">The maximum number of deliveries of the options.</param>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(NatsStreamOptions.DefaultMaxDeliver)]
    public void MaxDeliverIsUnlimitedOnTheServer(int maxDeliver)
    {
        var options = new NatsStreamOptions { MaxDeliver = maxDeliver, BackOff = [] };

        var config = NatsConsumerConfigFactory.Create(options, 6);

        Assert.Equal(-1, config.MaxDeliver);
    }

    /// <summary>
    /// With a back-off, the consumer gets the back-off, and its ack wait is the first entry, which is what the server
    /// applies.
    /// </summary>
    [Fact]
    public void BackOffIsSetAndAckWaitIsFirstBackOffEntry()
    {
        var options = new NatsStreamOptions
        {
            BackOff = [TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(10)],
            AckWait = TimeSpan.FromSeconds(90),
        };

        var config = NatsConsumerConfigFactory.Create(options, 6);

        Assert.Equal([TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(10)], config.Backoff);
        Assert.Equal(TimeSpan.FromSeconds(2), config.AckWait);
    }

    /// <summary>
    /// Without a back-off, the consumer has no back-off and the ack wait of the options.
    /// </summary>
    [Fact]
    public void AckWaitComesFromOptionsWhenBackOffIsEmpty()
    {
        var options = new NatsStreamOptions { BackOff = [], AckWait = TimeSpan.FromSeconds(90) };

        var config = NatsConsumerConfigFactory.Create(options, 6);

        Assert.Null(config.Backoff);
        Assert.Equal(TimeSpan.FromSeconds(90), config.AckWait);
    }

    /// <summary>
    /// The back-off of the configuration is a copy: changing the options later doesn't change it.
    /// </summary>
    [Fact]
    public void BackOffIsCopied()
    {
        var backOff = new[] { TimeSpan.FromSeconds(2) };
        var options = new NatsStreamOptions { BackOff = backOff };

        var config = NatsConsumerConfigFactory.Create(options, 6);
        backOff[0] = TimeSpan.FromSeconds(99);

        Assert.Equal([TimeSpan.FromSeconds(2)], config.Backoff);
    }

    /// <summary>
    /// <see langword="null"/> options throw <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void NullOptionsThrow()
    {
        var exception = Assert.Throws<ArgumentNullException>(() => NatsConsumerConfigFactory.Create(null!, 6));
        Assert.Equal("options", exception.ParamName);
    }
}
