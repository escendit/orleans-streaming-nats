// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Configuration;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamOptions"/>.
/// </summary>
public class NatsStreamOptionsTests
{
    /// <summary>
    /// The defaults are the platform conventions.
    /// </summary>
    [Fact]
    public void DefaultsMatchConventions()
    {
        var options = new NatsStreamOptions();

        Assert.Equal("EVENTS", options.StreamName);
        Assert.Equal("events", options.SubjectPrefix);
        Assert.Equal(32, options.PartitionCount);
        Assert.Equal("com.escendit.", options.TypePrefix);
        Assert.Equal(string.Empty, options.ConsumerPrefix);
        Assert.Null(options.AdditionalFilter);
        Assert.Equal(6, options.MaxDeliver);
        Assert.Equal(
            [
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(5),
                TimeSpan.FromSeconds(30),
                TimeSpan.FromMinutes(2),
                TimeSpan.FromMinutes(10),
            ],
            options.BackOff);
        Assert.Equal(TimeSpan.FromSeconds(60), options.AckWait);
        Assert.Equal(1000, options.MaxAckPending);
        Assert.Equal(100, options.FetchBatchSize);
        Assert.Equal("EVENTS_DLQ", options.DeadLetterStreamName);
        Assert.Equal("dlq.events", options.DeadLetterSubjectPrefix);
        Assert.Equal(TimeSpan.FromMinutes(2), options.DuplicateWindow);
        Assert.False(options.ProvisionStreams);
    }

    /// <summary>
    /// Every instance gets its own default back-off list, so changing one instance's list can't change another's.
    /// </summary>
    [Fact]
    public void DefaultBackOffIsNotSharedBetweenInstances()
    {
        var first = new NatsStreamOptions();
        var second = new NatsStreamOptions();

        Assert.NotSame(first.BackOff, second.BackOff);
    }
}
