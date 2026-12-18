// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Diagnostics;

using Escendit.Orleans.Streaming.Nats.Diagnostics;
using Escendit.Orleans.Streaming.Nats.Provider;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamingMetrics"/>, with a fake meter factory.
/// </summary>
public sealed class NatsStreamingMetricsTests : IDisposable
{
    private const string ProviderName = "nats";
    private const string StreamName = "EVENTS";
    private const string ConsumerName = "nats-6";

    private readonly FakeMeterFactory _meterFactory = new();
    private readonly MetricRecorder _recorder;
    private readonly NatsStreamingMetrics _metrics;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamingMetricsTests"/> class.
    /// </summary>
    public NatsStreamingMetricsTests()
    {
        _recorder = new(_meterFactory);
        _metrics = new(ProviderName, StreamName, _meterFactory);
    }

    /// <summary>
    /// Disposes the recorder and the meter factory.
    /// </summary>
    public void Dispose()
    {
        _recorder.Dispose();
        _meterFactory.Dispose();
    }

    /// <summary>
    /// The meter comes from the factory of the host, and is named after the library.
    /// </summary>
    [Fact]
    public void MetricsUseMeterFromFactory()
    {
        Assert.Same(_meterFactory, _metrics.Meter.Scope);
        Assert.Equal(NatsStreamingTelemetry.Name, _metrics.Meter.Name);
    }

    /// <summary>
    /// Without a factory, the metrics create their own meter, with the same name.
    /// </summary>
    [Fact]
    public void MetricsWithoutFactoryCreateOwnMeter()
    {
        var metrics = new NatsStreamingMetrics(ProviderName, StreamName, meterFactory: null);

        Assert.Equal(NatsStreamingTelemetry.Name, metrics.Meter.Name);
        Assert.Null(metrics.Meter.Scope);
    }

    /// <summary>
    /// A stored publish is counted with the messaging system, the provider, and the stream, and without an error.
    /// </summary>
    [Fact]
    public void SentIsRecordedWithProviderAndStream()
    {
        _metrics.RecordSent(errorType: null);

        var measurement = Assert.Single(_recorder.Get(NatsStreamingMetrics.SentMessagesName));
        Assert.Equal(NatsStreamingTelemetry.Name, measurement.MeterName);
        Assert.Equal(1, measurement.Value);
        Assert.Equal("nats", measurement.Tags["messaging.system"]);
        Assert.Equal("publish", measurement.Tags["messaging.operation.name"]);
        Assert.Equal(ProviderName, measurement.Tags["orleans.stream.provider"]);
        Assert.Equal(StreamName, measurement.Tags["escendit.streaming.nats.stream"]);
        Assert.False(measurement.Tags.ContainsKey("error.type"));
    }

    /// <summary>
    /// A failed publish is counted with its error type.
    /// </summary>
    [Fact]
    public void FailedSentIsRecordedWithErrorType()
    {
        _metrics.RecordSent(typeof(NatsPublishException).FullName);

        var measurement = Assert.Single(_recorder.Get(NatsStreamingMetrics.SentMessagesName));
        Assert.Equal(typeof(NatsPublishException).FullName, measurement.Tags["error.type"]);
    }

    /// <summary>
    /// A rejection is counted with a stable tag value for its reason.
    /// </summary>
    /// <param name="reasonName">The name of the <see cref="PublishRejectionReason"/>.</param>
    /// <param name="expectedTag">The tag value.</param>
    [Theory]
    [InlineData(nameof(PublishRejectionReason.NotACloudEvent), "not_a_cloud_event")]
    [InlineData(nameof(PublishRejectionReason.Envelope), "envelope")]
    [InlineData(nameof(PublishRejectionReason.Organization), "organization")]
    [InlineData(nameof(PublishRejectionReason.Mapping), "mapping")]
    [InlineData(nameof(PublishRejectionReason.Subject), "subject")]
    public void RejectionReasonsMapToSnakeCaseTags(string reasonName, string expectedTag)
    {
        _metrics.RecordRejected(Enum.Parse<PublishRejectionReason>(reasonName));

        var measurement = Assert.Single(_recorder.Get(NatsStreamingMetrics.RejectedName));
        Assert.Equal(1, measurement.Value);
        Assert.Equal(ProviderName, measurement.Tags["orleans.stream.provider"]);
        Assert.Equal(expectedTag, measurement.Tags["escendit.streaming.nats.reason"]);
    }

    /// <summary>
    /// Every rejection reason has a tag value.
    /// </summary>
    [Fact]
    public void EveryRejectionReasonHasTag()
    {
        Assert.All(Enum.GetValues<PublishRejectionReason>(), reason => Assert.NotEmpty(NatsStreamingMetrics.GetReasonTag(reason)));
    }

    /// <summary>
    /// An undefined rejection reason has no tag value.
    /// </summary>
    [Fact]
    public void UndefinedRejectionReasonThrows()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => NatsStreamingMetrics.GetReasonTag((PublishRejectionReason)42));
    }

    /// <summary>
    /// A redelivery is counted with the provider and the consumer.
    /// </summary>
    [Fact]
    public void RedeliveredIsRecordedWithConsumer()
    {
        _metrics.RecordRedelivered(ConsumerName);

        var measurement = Assert.Single(_recorder.Get(NatsStreamingMetrics.RedeliveredName));
        Assert.Equal(1, measurement.Value);
        Assert.Equal(ProviderName, measurement.Tags["orleans.stream.provider"]);
        Assert.Equal(ConsumerName, measurement.Tags["messaging.consumer.group.name"]);
    }

    /// <summary>
    /// A dead-lettered message is counted with the provider, the consumer, and the reason.
    /// </summary>
    [Fact]
    public void DeadLetteredIsRecordedWithReason()
    {
        _metrics.RecordDeadLettered(ConsumerName, "decode-failed");

        var measurement = Assert.Single(_recorder.Get(NatsStreamingMetrics.DeadLetteredName));
        Assert.Equal(1, measurement.Value);
        Assert.Equal(ProviderName, measurement.Tags["orleans.stream.provider"]);
        Assert.Equal(ConsumerName, measurement.Tags["messaging.consumer.group.name"]);
        Assert.Equal("decode-failed", measurement.Tags["escendit.streaming.nats.reason"]);
    }

    /// <summary>
    /// The provider and stream names are required.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The stream name.</param>
    [Theory]
    [InlineData("", StreamName)]
    [InlineData(ProviderName, "")]
    public void EmptyNameThrows(string providerName, string streamName)
    {
        Assert.Throws<ArgumentException>(() => new NatsStreamingMetrics(providerName, streamName, _meterFactory));
    }
}
