// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Configuration;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Microsoft.Extensions.Options;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamOptionsValidator"/>.
/// </summary>
public class NatsStreamOptionsValidatorTests
{
    private const string ProviderName = "orders";

    /// <summary>
    /// The default options are valid.
    /// </summary>
    [Fact]
    public void DefaultOptionsAreValid()
    {
        var result = Validate(new NatsStreamOptions());

        Assert.True(result.Succeeded);
    }

    /// <summary>
    /// A partition count outside <c>[1, 1024]</c> fails.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(1025)]
    public void InvalidPartitionCountFails(int partitionCount)
    {
        var result = Validate(new NatsStreamOptions { PartitionCount = partitionCount });

        AssertSingleFailure(result, nameof(NatsStreamOptions.PartitionCount));
    }

    /// <summary>
    /// The bounds of the partition count are valid.
    /// </summary>
    /// <param name="partitionCount">The partition count.</param>
    [Theory]
    [InlineData(1)]
    [InlineData(1024)]
    public void PartitionCountBoundsAreValid(int partitionCount)
    {
        var result = Validate(new NatsStreamOptions { PartitionCount = partitionCount });

        Assert.True(result.Succeeded);
    }

    /// <summary>
    /// A subject prefix with an empty or invalid token fails.
    /// </summary>
    /// <param name="subjectPrefix">The subject prefix.</param>
    [Theory]
    [InlineData("")]
    [InlineData("a..b")]
    [InlineData("a.")]
    [InlineData("a.*")]
    [InlineData("a.>")]
    [InlineData("a b")]
    public void InvalidSubjectPrefixFails(string subjectPrefix)
    {
        var result = Validate(new NatsStreamOptions { SubjectPrefix = subjectPrefix });

        AssertSingleFailure(result, nameof(NatsStreamOptions.SubjectPrefix));
    }

    /// <summary>
    /// A consumer prefix that isn't a valid NATS name fails.
    /// </summary>
    /// <param name="consumerPrefix">The consumer prefix.</param>
    [Theory]
    [InlineData("a.b")]
    [InlineData("a b")]
    [InlineData("a*")]
    [InlineData("a>")]
    [InlineData("a/b")]
    public void InvalidConsumerPrefixFails(string consumerPrefix)
    {
        var result = Validate(new NatsStreamOptions { ConsumerPrefix = consumerPrefix });

        AssertSingleFailure(result, nameof(NatsStreamOptions.ConsumerPrefix));
    }

    /// <summary>
    /// A <see langword="null"/> consumer prefix fails; no prefix is the empty string.
    /// </summary>
    [Fact]
    public void NullConsumerPrefixFails()
    {
        var result = Validate(new NatsStreamOptions { ConsumerPrefix = null! });

        AssertSingleFailure(result, nameof(NatsStreamOptions.ConsumerPrefix));
    }

    /// <summary>
    /// A consumer prefix that is a valid name on its own, but makes the name of the last partition's consumer longer
    /// than 255 UTF-8 bytes, fails.
    /// </summary>
    [Fact]
    public void ConsumerPrefixThatMakesConsumerNameTooLongFails()
    {
        // 254 bytes on its own; "-31" makes the last consumer name 257 bytes.
        var result = Validate(new NatsStreamOptions { ConsumerPrefix = new string('a', 254) });

        AssertSingleFailure(result, nameof(NatsStreamOptions.ConsumerPrefix));
    }

    /// <summary>
    /// A stream name that isn't a valid NATS name fails.
    /// </summary>
    /// <param name="streamName">The stream name.</param>
    [Theory]
    [InlineData("")]
    [InlineData("EVENTS.1")]
    [InlineData("EVENTS*")]
    [InlineData("EVENTS/1")]
    [InlineData("EVENTS\\1")]
    [InlineData("EVENTS 1")]
    public void InvalidStreamNameFails(string streamName)
    {
        var result = Validate(new NatsStreamOptions { StreamName = streamName });

        AssertSingleFailure(result, nameof(NatsStreamOptions.StreamName));
    }

    /// <summary>
    /// A type prefix that doesn't end with <c>.</c>, or has an invalid token, fails.
    /// </summary>
    /// <param name="typePrefix">The type prefix.</param>
    [Theory]
    [InlineData("")]
    [InlineData(".")]
    [InlineData("com.escendit")]
    [InlineData("com..x.")]
    [InlineData("com.esc*ndit.")]
    public void InvalidTypePrefixFails(string typePrefix)
    {
        var result = Validate(new NatsStreamOptions { TypePrefix = typePrefix });

        AssertSingleFailure(result, nameof(NatsStreamOptions.TypePrefix));
    }

    /// <summary>
    /// An additional filter that is empty, has an empty or invalid token, or uses <c>&gt;</c> anywhere but as the
    /// whole last token, fails.
    /// </summary>
    /// <param name="additionalFilter">The additional filter.</param>
    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("a..b")]
    [InlineData("a.")]
    [InlineData(">.a")]
    [InlineData("a b")]
    [InlineData("a>")]
    [InlineData("a*")]
    public void InvalidAdditionalFilterFails(string additionalFilter)
    {
        var result = Validate(new NatsStreamOptions { AdditionalFilter = additionalFilter });

        AssertSingleFailure(result, nameof(NatsStreamOptions.AdditionalFilter));
    }

    /// <summary>
    /// An additional filter of valid tokens, <c>*</c> tokens, and a last <c>&gt;</c> token, passes.
    /// </summary>
    /// <param name="additionalFilter">The additional filter.</param>
    [Theory]
    [InlineData("org-01.>")]
    [InlineData("*.sales.>")]
    [InlineData("org-01")]
    [InlineData(">")]
    [InlineData("*")]
    public void ValidAdditionalFilterPasses(string additionalFilter)
    {
        var result = Validate(new NatsStreamOptions { AdditionalFilter = additionalFilter });

        Assert.True(result.Succeeded);
    }

    /// <summary>
    /// A back-off list with as many entries as <see cref="NatsStreamOptions.MaxDeliver"/> fails: its last entry
    /// would never be used.
    /// </summary>
    [Fact]
    public void BackOffWithAsManyEntriesAsMaxDeliverFails()
    {
        var result = Validate(new NatsStreamOptions { MaxDeliver = 5 });

        AssertSingleFailure(result, nameof(NatsStreamOptions.BackOff));
    }

    /// <summary>
    /// A back-off list with more entries than <see cref="NatsStreamOptions.MaxDeliver"/> fails.
    /// </summary>
    [Fact]
    public void BackOffWithMoreEntriesThanMaxDeliverFails()
    {
        var result = Validate(new NatsStreamOptions { MaxDeliver = 3 });

        AssertSingleFailure(result, nameof(NatsStreamOptions.BackOff));
    }

    /// <summary>
    /// A back-off list with fewer entries than <see cref="NatsStreamOptions.MaxDeliver"/> passes, including an
    /// empty one.
    /// </summary>
    /// <param name="maxDeliver">The maximum number of deliveries.</param>
    /// <param name="backOffCount">The number of back-off entries.</param>
    [Theory]
    [InlineData(6, 5)]
    [InlineData(2, 1)]
    [InlineData(1, 0)]
    public void BackOffWithFewerEntriesThanMaxDeliverPasses(int maxDeliver, int backOffCount)
    {
        var backOff = Enumerable.Repeat(TimeSpan.FromSeconds(1), backOffCount).ToArray();

        var result = Validate(new NatsStreamOptions { MaxDeliver = maxDeliver, BackOff = backOff });

        Assert.True(result.Succeeded);
    }

    /// <summary>
    /// A <see langword="null"/> back-off list fails; no back-off is an empty list.
    /// </summary>
    [Fact]
    public void NullBackOffFails()
    {
        var result = Validate(new NatsStreamOptions { BackOff = null! });

        AssertSingleFailure(result, nameof(NatsStreamOptions.BackOff));
    }

    /// <summary>
    /// A back-off entry that is zero or negative fails.
    /// </summary>
    /// <param name="ticks">The entry, in ticks.</param>
    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void NonPositiveBackOffEntryFails(long ticks)
    {
        var backOff = new[] { TimeSpan.FromSeconds(1), TimeSpan.FromTicks(ticks) };

        var result = Validate(new NatsStreamOptions { BackOff = backOff });

        AssertSingleFailure(result, nameof(NatsStreamOptions.BackOff));
    }

    /// <summary>
    /// An acknowledgement wait that is zero or negative fails.
    /// </summary>
    /// <param name="ticks">The acknowledgement wait, in ticks.</param>
    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void NonPositiveAckWaitFails(long ticks)
    {
        var result = Validate(new NatsStreamOptions { AckWait = TimeSpan.FromTicks(ticks) });

        AssertSingleFailure(result, nameof(NatsStreamOptions.AckWait));
    }

    /// <summary>
    /// A duplicate window that is zero or negative fails.
    /// </summary>
    /// <param name="ticks">The duplicate window, in ticks.</param>
    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void NonPositiveDuplicateWindowFails(long ticks)
    {
        var result = Validate(new NatsStreamOptions { DuplicateWindow = TimeSpan.FromTicks(ticks) });

        AssertSingleFailure(result, nameof(NatsStreamOptions.DuplicateWindow));
    }

    /// <summary>
    /// A maximum number of deliveries below 1 fails.
    /// </summary>
    /// <param name="maxDeliver">The maximum number of deliveries.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void MaxDeliverBelowOneFails(int maxDeliver)
    {
        var result = Validate(new NatsStreamOptions { MaxDeliver = maxDeliver, BackOff = [] });

        AssertSingleFailure(result, nameof(NatsStreamOptions.MaxDeliver));
    }

    /// <summary>
    /// A maximum number of pending acknowledgements below 1 fails.
    /// </summary>
    /// <param name="maxAckPending">The maximum number of pending acknowledgements.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void MaxAckPendingBelowOneFails(int maxAckPending)
    {
        var result = Validate(new NatsStreamOptions { MaxAckPending = maxAckPending, FetchBatchSize = 1 });

        AssertSingleFailure(result, nameof(NatsStreamOptions.MaxAckPending));
    }

    /// <summary>
    /// A fetch batch size below 1 fails.
    /// </summary>
    /// <param name="fetchBatchSize">The fetch batch size.</param>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void FetchBatchSizeBelowOneFails(int fetchBatchSize)
    {
        var result = Validate(new NatsStreamOptions { FetchBatchSize = fetchBatchSize });

        AssertSingleFailure(result, nameof(NatsStreamOptions.FetchBatchSize));
    }

    /// <summary>
    /// A fetch batch size above the maximum number of pending acknowledgements fails: such a batch could never be
    /// filled.
    /// </summary>
    [Fact]
    public void FetchBatchSizeAboveMaxAckPendingFails()
    {
        var result = Validate(new NatsStreamOptions { MaxAckPending = 50, FetchBatchSize = 51 });

        AssertSingleFailure(result, nameof(NatsStreamOptions.FetchBatchSize));
    }

    /// <summary>
    /// A dead-letter stream with the same name as the stream fails.
    /// </summary>
    [Fact]
    public void DeadLetterStreamNameEqualToStreamNameFails()
    {
        var result = Validate(new NatsStreamOptions { DeadLetterStreamName = "EVENTS" });

        AssertSingleFailure(result, nameof(NatsStreamOptions.DeadLetterStreamName));
    }

    /// <summary>
    /// A dead-letter subject prefix that equals the subject prefix, or of which either is a token prefix of the
    /// other, fails.
    /// </summary>
    /// <param name="subjectPrefix">The subject prefix.</param>
    /// <param name="deadLetterSubjectPrefix">The dead-letter subject prefix.</param>
    [Theory]
    [InlineData("events", "events")]
    [InlineData("events", "events.dlq")]
    [InlineData("dlq", "dlq.events")]
    public void OverlappingDeadLetterSubjectPrefixFails(string subjectPrefix, string deadLetterSubjectPrefix)
    {
        var result = Validate(
            new NatsStreamOptions { SubjectPrefix = subjectPrefix, DeadLetterSubjectPrefix = deadLetterSubjectPrefix });

        AssertSingleFailure(result, nameof(NatsStreamOptions.DeadLetterSubjectPrefix));
    }

    /// <summary>
    /// A dead-letter subject prefix that starts with the same characters as the subject prefix, but not with the
    /// same tokens, passes.
    /// </summary>
    /// <param name="subjectPrefix">The subject prefix.</param>
    /// <param name="deadLetterSubjectPrefix">The dead-letter subject prefix.</param>
    [Theory]
    [InlineData("events", "eventsx")]
    [InlineData("eventsx", "events")]
    [InlineData("events", "dlq.events")]
    public void NonOverlappingDeadLetterSubjectPrefixPasses(string subjectPrefix, string deadLetterSubjectPrefix)
    {
        var result = Validate(
            new NatsStreamOptions { SubjectPrefix = subjectPrefix, DeadLetterSubjectPrefix = deadLetterSubjectPrefix });

        Assert.True(result.Succeeded);
    }

    /// <summary>
    /// Every broken rule is reported, not only the first.
    /// </summary>
    [Fact]
    public void AllFailuresAreReported()
    {
        var result = Validate(new NatsStreamOptions { PartitionCount = 0, StreamName = "a.b" });

        Assert.True(result.Failed);
        Assert.NotNull(result.Failures);
        Assert.Equal(2, result.Failures.Count());
        Assert.Contains(result.Failures, failure => failure.Contains(": PartitionCount ", StringComparison.Ordinal));
        Assert.Contains(result.Failures, failure => failure.Contains(": StreamName ", StringComparison.Ordinal));
    }

    /// <summary>
    /// A failure message names the provider, the property, its value, and the reason.
    /// </summary>
    [Fact]
    public void FailureMessageNamesProviderAndProperty()
    {
        var result = Validate(new NatsStreamOptions { ConsumerPrefix = "a.b" });

        Assert.NotNull(result.Failures);
        Assert.Equal(
            "NATS stream provider 'orders': ConsumerPrefix 'a.b' contains '.'.",
            Assert.Single(result.Failures));
    }

    /// <summary>
    /// Unnamed options are reported as the <c>default</c> provider.
    /// </summary>
    [Fact]
    public void UnnamedOptionsAreReportedAsDefaultProvider()
    {
        var result = new NatsStreamOptionsValidator().Validate(null, new NatsStreamOptions { ConsumerPrefix = "a.b" });

        Assert.NotNull(result.Failures);
        Assert.StartsWith("NATS stream provider 'default': ", Assert.Single(result.Failures), StringComparison.Ordinal);
    }

    /// <summary>
    /// <see langword="null"/> options throw <see cref="ArgumentNullException"/>.
    /// </summary>
    [Fact]
    public void NullOptionsThrows()
    {
        var exception = Assert.Throws<ArgumentNullException>(
            () => new NatsStreamOptionsValidator().Validate(ProviderName, null!));
        Assert.Equal("options", exception.ParamName);
    }

    private static ValidateOptionsResult Validate(NatsStreamOptions options) =>
        new NatsStreamOptionsValidator().Validate(ProviderName, options);

    private static void AssertSingleFailure(ValidateOptionsResult result, string propertyName)
    {
        Assert.True(result.Failed);
        Assert.NotNull(result.Failures);
        var failure = Assert.Single(result.Failures);
        Assert.Contains($": {propertyName} ", failure, StringComparison.Ordinal);
    }
}
