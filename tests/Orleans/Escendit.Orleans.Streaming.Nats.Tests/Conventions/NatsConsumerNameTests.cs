// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Conventions;

using Escendit.Orleans.Streaming.Nats.Conventions;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsConsumerName"/>.
/// </summary>
public class NatsConsumerNameTests
{
    /// <summary>
    /// With an empty prefix, the consumer name is the partition alone.
    /// </summary>
    [Fact]
    public void EmptyPrefixGivesPartitionOnly()
    {
        Assert.Equal("6", NatsConsumerName.Create(string.Empty, 6));
    }

    /// <summary>
    /// A prefix is joined to the partition with <c>-</c>.
    /// </summary>
    [Fact]
    public void PrefixIsJoinedWithHyphen()
    {
        Assert.Equal("domain-server-6", NatsConsumerName.Create("domain-server", 6));
    }

    /// <summary>
    /// A <see langword="null"/> prefix throws <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void NullPrefixThrows()
    {
        var exception = Assert.Throws<ArgumentNullException>(() => NatsConsumerName.Create(null!, 6));
        Assert.Equal("consumerPrefix", exception.ParamName);
    }

    /// <summary>
    /// A negative partition throws <see cref="ArgumentOutOfRangeException"/>.
    /// </summary>
    [Fact]
    public void NegativePartitionThrows()
    {
        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => NatsConsumerName.Create("domain-server", -1));
        Assert.Equal("partition", exception.ParamName);
    }
}
