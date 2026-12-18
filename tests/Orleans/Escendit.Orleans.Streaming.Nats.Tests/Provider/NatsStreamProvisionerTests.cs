// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Provider;
using global::Orleans.Runtime;
using Microsoft.Extensions.Logging;
using NATS.Client.JetStream.Models;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsStreamProvisioner"/>, with an in-memory JetStream.
/// </summary>
public sealed class NatsStreamProvisionerTests
{
    private const string ProviderName = "nats";
    private const string EventStream = "EVENTS";
    private const string EventSubject = "events.>";
    private const string DeadLetterStream = "EVENTS_DLQ";
    private const string DeadLetterSubject = "dlq.events.>";

    private readonly FakeNatsJetStreamStreamClient _client = new();
    private readonly FakeLogger<NatsStreamProvisioner> _logger = new();

    /// <summary>
    /// Gets the streams and the subject each must capture.
    /// </summary>
    /// <value>The stream name and the subject.</value>
    public static TheoryData<string, string> ExpectedStreams { get; } = new()
    {
        { EventStream, EventSubject },
        { DeadLetterStream, DeadLetterSubject },
    };

    /// <summary>
    /// Gets subjects of the event stream that capture <c>events.&gt;</c> without being equal to it.
    /// </summary>
    /// <value>The subjects of the event stream.</value>
    public static TheoryData<string[]> CoveringEventSubjects { get; } = new()
    {
        new[] { ">" },
        new[] { "*.>" },
        new[] { "other.>", "events.>" },
    };

    /// <summary>
    /// Gets streams that don't capture their subject: the stream name, its subjects, and the subject it must capture.
    /// </summary>
    /// <value>The stream name, its subjects, and the expected subject.</value>
    public static TheoryData<string, string[], string> NonCapturingStreams { get; } = new()
    {
        { EventStream, new[] { "events.*" }, EventSubject },
        { EventStream, new[] { "events.0.>" }, EventSubject },
        { EventStream, Array.Empty<string>(), EventSubject },
        { DeadLetterStream, new[] { "dlq.other.>" }, DeadLetterSubject },
    };

    /// <summary>
    /// With provisioning off, streams that exist and capture their subjects pass the verification.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task VerificationPassesWhenBothStreamsCaptureTheirSubjects()
    {
        AddBothStreams();

        await CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Empty(_client.Created);
        Assert.Empty(_client.Updated);
    }

    /// <summary>
    /// A stream passes when one of its subjects covers the expected subject, even if none is equal to it.
    /// </summary>
    /// <param name="subjects">The subjects of the event stream.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [MemberData(nameof(CoveringEventSubjects))]
    public async Task VerificationAcceptsStreamsWhoseSubjectsCoverTheExpectedSubjects(string[] subjects)
    {
        _client.Add(new StreamConfig(EventStream, subjects));
        _client.Add(new StreamConfig(DeadLetterStream, ["dlq.>"]));

        await CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Empty(_client.Created);
        Assert.Empty(_client.Updated);
    }

    /// <summary>
    /// With provisioning off, a missing stream stops the start, with a message that names the provider, the stream,
    /// and the subject the stream must capture.
    /// </summary>
    /// <param name="missingStream">The stream that doesn't exist.</param>
    /// <param name="subject">The subject it must capture.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [MemberData(nameof(ExpectedStreams))]
    public async Task VerificationFailsWhenAStreamIsMissing(string missingStream, string subject)
    {
        AddBothStreams();
        _client.Remove(missingStream);

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken));

        Assert.Equal(
            $"NATS stream provider '{ProviderName}': stream '{missingStream}' doesn't exist. Create it with the subject "
            + $"'{subject}', or set ProvisionStreams to let the provider create it.",
            exception.Message);
    }

    /// <summary>
    /// With provisioning off, a stream that doesn't capture its subject stops the start, with a message that names
    /// the provider, the stream, the subject, and the subjects the stream has.
    /// </summary>
    /// <param name="streamName">The stream.</param>
    /// <param name="subjects">Its subjects.</param>
    /// <param name="subject">The subject it must capture.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [MemberData(nameof(NonCapturingStreams))]
    public async Task VerificationFailsWhenAStreamDoesNotCaptureItsSubjects(string streamName, string[] subjects, string subject)
    {
        ArgumentNullException.ThrowIfNull(subjects);
        AddBothStreams();
        _client.Add(new StreamConfig(streamName, subjects));

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken));

        var shownSubjects = subjects.Length == 0 ? $"'{streamName}'" : string.Join(", ", subjects.Select(s => $"'{s}'"));
        Assert.Equal(
            $"NATS stream provider '{ProviderName}': stream '{streamName}' doesn't capture the subject '{subject}' "
            + $"(its subjects: {shownSubjects}). Add the subject to the stream, or set ProvisionStreams to let the "
            + "provider add it.",
            exception.Message);
    }

    /// <summary>
    /// The problems of both streams are reported together, one per line, so one failed start shows them all.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task VerificationReportsTheProblemsOfBothStreams()
    {
        _client.Add(new StreamConfig(DeadLetterStream, ["dlq.other.>"]));

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken));

        var lines = exception.Message.Split(Environment.NewLine);
        Assert.Collection(
            lines,
            line => Assert.Contains($"stream '{EventStream}' doesn't exist", line, StringComparison.Ordinal),
            line => Assert.Contains($"stream '{DeadLetterStream}' doesn't capture", line, StringComparison.Ordinal));
    }

    /// <summary>
    /// With provisioning off, the provider never creates or changes a stream, even when one is missing.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task VerificationNeverCreatesOrUpdatesAStream()
    {
        _client.Add(new StreamConfig(DeadLetterStream, ["dlq.other.>"]));

        await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken));

        Assert.Empty(_client.Created);
        Assert.Empty(_client.Updated);
        Assert.Equal(["dlq.other.>"], _client.Streams[DeadLetterStream].Subjects);
    }

    /// <summary>
    /// Every request is cancelled by the token of the start.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task VerificationPassesTheCancellationTokenToTheClient()
    {
        AddBothStreams();
        using var cancellation = new CancellationTokenSource();

        await CreateProvisioner().EnsureStreamsAsync(cancellation.Token);

        Assert.Equal(2, _client.Tokens.Count);
        Assert.All(_client.Tokens, token => Assert.Equal(cancellation.Token, token));
    }

    /// <summary>
    /// A stream that can't be read, for example because the server is unreachable or the connection lacks the
    /// permission, stops the start with a message that names the provider and the stream, and keeps the cause.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task VerificationNamesTheStreamWhenTheClientFails()
    {
        var cause = new InvalidOperationException("Permissions violation.");
        _client.Exception = cause;

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken));

        Assert.Equal(
            $"NATS stream provider '{ProviderName}': stream '{EventStream}' can't be checked: Permissions violation.",
            exception.Message);
        Assert.Same(cause, exception.InnerException);
    }

    /// <summary>
    /// A cancelled start isn't reported as a broken stream.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task VerificationLetsCancellationThrough()
    {
        _client.Exception = new OperationCanceledException();

        await Assert.ThrowsAsync<OperationCanceledException>(
            () => CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken));
    }

    /// <summary>
    /// Each verified stream is logged, with the provider, the stream, and the subject.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task VerificationLogsEachVerifiedStream()
    {
        AddBothStreams();

        await CreateProvisioner().EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Collection(
            _logger.Entries,
            entry => AssertStreamLogged(entry, EventStream, EventSubject),
            entry => AssertStreamLogged(entry, DeadLetterStream, DeadLetterSubject));
    }

    private static void AssertStreamLogged(FakeLogger<NatsStreamProvisioner>.LogEntry entry, string streamName, string subject)
    {
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.Equal(ProviderName, entry.Properties["ProviderName"]);
        Assert.Equal(streamName, entry.Properties["StreamName"]);
        Assert.Equal(subject, entry.Properties["Subject"]);
    }

    private void AddBothStreams()
    {
        _client.Add(new StreamConfig(EventStream, [EventSubject]));
        _client.Add(new StreamConfig(DeadLetterStream, [DeadLetterSubject]));
    }

    private NatsStreamProvisioner CreateProvisioner(Action<NatsStreamOptions>? configure = null)
    {
        var options = new NatsStreamOptions();
        configure?.Invoke(options);
        return new(ProviderName, options, _client, _logger);
    }
}
