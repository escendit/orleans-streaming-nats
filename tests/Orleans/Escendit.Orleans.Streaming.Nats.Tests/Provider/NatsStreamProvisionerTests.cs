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
    private const int NotMergedEventId = 25;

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

    /// <summary>
    /// With provisioning on, missing streams are created: on file storage, with limits retention, the configured
    /// duplicate window, and the subject each must capture.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningCreatesBothStreamsWithTheConfiguredSettings()
    {
        var duplicateWindow = TimeSpan.FromMinutes(5);

        await CreateProvisioner(options =>
        {
            options.ProvisionStreams = true;
            options.DuplicateWindow = duplicateWindow;
        }).EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Collection(
            _client.Created,
            config => AssertProvisioned(config, EventStream, EventSubject, duplicateWindow),
            config => AssertProvisioned(config, DeadLetterStream, DeadLetterSubject, duplicateWindow));
        Assert.Empty(_client.Updated);
    }

    /// <summary>
    /// With provisioning on, the streams are named after the options, and capture the configured subject prefixes.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningUsesTheConfiguredStreamsAndSubjects()
    {
        await CreateProvisioner(options =>
        {
            options.ProvisionStreams = true;
            options.StreamName = "ORDERS";
            options.SubjectPrefix = "orders.in";
            options.DeadLetterStreamName = "ORDERS_DLQ";
            options.DeadLetterSubjectPrefix = "orders-dlq";
        }).EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Collection(
            _client.Created,
            config => AssertProvisioned(config, "ORDERS", "orders.in.>", NatsStreamOptions.DefaultDuplicateWindow),
            config => AssertProvisioned(config, "ORDERS_DLQ", "orders-dlq.>", NatsStreamOptions.DefaultDuplicateWindow));
    }

    /// <summary>
    /// With provisioning on, an existing stream keeps the settings an operator chose, and its other subjects. Only the
    /// duplicate window is set, and the subject is added.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningKeepsTheSettingsOfAnExistingStream()
    {
        AddBothStreams();
        _client.Add(new StreamConfig(EventStream, ["other.>"])
        {
            NumReplicas = 3,
            MaxAge = TimeSpan.FromDays(7),
            Description = "Managed by operations.",
        });

        await CreateProvisioner(options =>
        {
            options.ProvisionStreams = true;
            options.DuplicateWindow = TimeSpan.FromMinutes(5);
        }).EnsureStreamsAsync(TestContext.Current.CancellationToken);

        var updated = _client.Updated.Single(config => config.Name == EventStream);
        Assert.Equal(["other.>", EventSubject], updated.Subjects);
        Assert.Equal(3, updated.NumReplicas);
        Assert.Equal(TimeSpan.FromDays(7), updated.MaxAge);
        Assert.Equal("Managed by operations.", updated.Description);
        Assert.Equal(TimeSpan.FromMinutes(5), updated.DuplicateWindow);
        Assert.Empty(_client.Created);
    }

    /// <summary>
    /// With provisioning on, a stream whose subjects already cover the subject keeps them as they are.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningKeepsSubjectsThatAlreadyCaptureTheSubject()
    {
        AddBothStreams();
        _client.Add(new StreamConfig(EventStream, [">"]));

        await CreateProvisioner(options =>
        {
            options.ProvisionStreams = true;
            options.DuplicateWindow = TimeSpan.FromMinutes(5);
        }).EnsureStreamsAsync(TestContext.Current.CancellationToken);

        var updated = _client.Updated.Single(config => config.Name == EventStream);
        Assert.Equal([">"], updated.Subjects);
    }

    /// <summary>
    /// With provisioning on, a stream without subjects, which captures its own name, keeps capturing it when the
    /// subject is added.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningKeepsTheImplicitSubjectOfAStreamWithoutSubjects()
    {
        AddBothStreams();
        _client.Add(new StreamConfig(EventStream, []));

        await CreateProvisioner(options => options.ProvisionStreams = true)
            .EnsureStreamsAsync(TestContext.Current.CancellationToken);

        var updated = Assert.Single(_client.Updated);
        Assert.Equal([EventStream, EventSubject], updated.Subjects);
    }

    /// <summary>
    /// With provisioning on, streams that already have the settings and the subject aren't updated.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningDoesNotUpdateAStreamThatAlreadyMatches()
    {
        AddBothStreams();

        await CreateProvisioner(options => options.ProvisionStreams = true)
            .EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Empty(_client.Created);
        Assert.Empty(_client.Updated);
    }

    /// <summary>
    /// With provisioning on, an existing stream whose storage or retention differs can't be merged, because NATS can't
    /// change either on an existing stream. If it doesn't capture the subject, it stops the start.
    /// </summary>
    /// <param name="storage">The storage of the existing stream.</param>
    /// <param name="retention">The retention of the existing stream.</param>
    /// <param name="setting">The setting the message names, with the actual and the expected value.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(StreamConfigStorage.Memory, StreamConfigRetention.Limits, "the storage 'Memory', but the provider provisions 'File'")]
    [InlineData(StreamConfigStorage.File, StreamConfigRetention.Workqueue, "the retention 'Workqueue', but the provider provisions 'Limits'")]
    [InlineData(StreamConfigStorage.File, StreamConfigRetention.Interest, "the retention 'Interest', but the provider provisions 'Limits'")]
    public async Task ProvisioningFailsWhenAnExistingStreamHasOtherStorageOrRetentionAndDoesNotCaptureTheSubject(
        StreamConfigStorage storage,
        StreamConfigRetention retention,
        string setting)
    {
        AddBothStreams();
        _client.Add(new StreamConfig(EventStream, ["other.>"]) { Storage = storage, Retention = retention });

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner(options => options.ProvisionStreams = true)
                .EnsureStreamsAsync(TestContext.Current.CancellationToken));

        Assert.Equal(
            $"NATS stream provider '{ProviderName}': stream '{EventStream}' doesn't capture the subject '{EventSubject}' "
            + $"(its subjects: 'other.>'), and can't be merged: it has {setting}, and NATS can't change that on an "
            + "existing stream. Add the subject to the stream, or recreate it.",
            exception.Message);
        Assert.Empty(_client.Updated);
    }

    /// <summary>
    /// With provisioning on, an existing stream whose storage or retention differs, but that captures the subject, is
    /// used as it is: it isn't updated, and a warning says why it wasn't merged.
    /// </summary>
    /// <param name="storage">The storage of the existing stream.</param>
    /// <param name="retention">The retention of the existing stream.</param>
    /// <returns>A task that completes when the test is done.</returns>
    [Theory]
    [InlineData(StreamConfigStorage.Memory, StreamConfigRetention.Limits)]
    [InlineData(StreamConfigStorage.File, StreamConfigRetention.Interest)]
    public async Task ProvisioningUsesAnExistingStreamWithOtherStorageOrRetentionThatCapturesTheSubject(
        StreamConfigStorage storage,
        StreamConfigRetention retention)
    {
        AddBothStreams();
        _client.Add(new StreamConfig(EventStream, [EventSubject]) { Storage = storage, Retention = retention });

        await CreateProvisioner(options => options.ProvisionStreams = true)
            .EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Empty(_client.Updated);
        var warning = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(NotMergedEventId, warning.EventId.Id);
        Assert.Equal(EventStream, warning.Properties["StreamName"]);
    }

    /// <summary>
    /// With provisioning on, a stream that another provider or silo created between the read and the create is merged
    /// instead of stopping the start.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningMergesAStreamThatWasCreatedConcurrently()
    {
        _client.Add(CreateStreamConfig(DeadLetterStream, DeadLetterSubject));
        _client.BeforeNextWrite = () => _client.Add(CreateStreamConfig(EventStream, "other.>"));

        await CreateProvisioner(options => options.ProvisionStreams = true)
            .EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Empty(_client.Created);
        Assert.Equal(["other.>", EventSubject], _client.Streams[EventStream].Subjects);
    }

    /// <summary>
    /// With provisioning on, when another writer overwrites the merged stream and drops the subject, the stream is
    /// merged again, and keeps the other writer's subjects.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningMergesAgainWhenAConcurrentUpdateDropsTheSubject()
    {
        AddBothStreams();
        _client.Add(CreateStreamConfig(EventStream, "other.>"));
        _client.AfterUpdate = () =>
        {
            _client.AfterUpdate = null;
            _client.Add(new StreamConfig(EventStream, ["other.>", "billing.>"]));
        };

        await CreateProvisioner(options => options.ProvisionStreams = true)
            .EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Equal(2, _client.Updated.Count);
        Assert.Equal(["other.>", "billing.>", EventSubject], _client.Streams[EventStream].Subjects);
    }

    /// <summary>
    /// With provisioning on, a stream that keeps losing the subject to other writers stops the start after a bounded
    /// number of merges, with a message that names the provider, the stream, and the subject.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningFailsWhenConcurrentUpdatesKeepDroppingTheSubject()
    {
        AddBothStreams();
        _client.Add(CreateStreamConfig(EventStream, "other.>"));
        _client.AfterUpdate = () => _client.Add(CreateStreamConfig(EventStream, "other.>"));

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner(options => options.ProvisionStreams = true)
                .EnsureStreamsAsync(TestContext.Current.CancellationToken));

        Assert.Equal(NatsStreamProvisioner.MaxWriteAttempts, _client.Updated.Count);
        Assert.Equal(
            $"NATS stream provider '{ProviderName}': stream '{EventStream}' still doesn't capture the subject "
            + $"'{EventSubject}' after {NatsStreamProvisioner.MaxWriteAttempts} updates: something else keeps "
            + "updating the stream.",
            exception.Message);
    }

    /// <summary>
    /// With provisioning on, a stream that can't be updated, for example because the connection lacks the permission,
    /// is used as it is when it already captures the subject, and a warning says why it wasn't merged.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningUsesAStreamItCannotUpdateWhenItCapturesTheSubject()
    {
        AddBothStreams();
        _client.Add(CreateStreamConfig(EventStream, EventSubject) with { DuplicateWindow = TimeSpan.FromMinutes(1) });
        _client.WriteException = new InvalidOperationException("Permissions violation.");

        await CreateProvisioner(options => options.ProvisionStreams = true)
            .EnsureStreamsAsync(TestContext.Current.CancellationToken);

        var warning = Assert.Single(_logger.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(NotMergedEventId, warning.EventId.Id);
        Assert.Equal("Permissions violation.", warning.Properties["Reason"]);
    }

    /// <summary>
    /// With provisioning on, a stream that can't be created, for example because another stream already captures its
    /// subjects, stops the start with a message that names the provider and the stream, and keeps the cause.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningNamesTheStreamWhenItCannotBeCreated()
    {
        var cause = new InvalidOperationException("Subjects overlap with an existing stream.");
        _client.WriteException = cause;

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner(options => options.ProvisionStreams = true)
                .EnsureStreamsAsync(TestContext.Current.CancellationToken));

        Assert.Equal(
            $"NATS stream provider '{ProviderName}': stream '{EventStream}' can't be created: Subjects overlap with an existing stream.",
            exception.Message);
        Assert.Same(cause, exception.InnerException);
    }

    /// <summary>
    /// With provisioning on, a stream that can't be updated stops the start with a message that names the provider and
    /// the stream, and keeps the cause.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningNamesTheStreamWhenItCannotBeUpdated()
    {
        AddBothStreams();
        _client.Add(new StreamConfig(EventStream, ["other.>"]));
        var cause = new InvalidOperationException("Permissions violation.");
        _client.WriteException = cause;

        var exception = await Assert.ThrowsAsync<OrleansConfigurationException>(
            () => CreateProvisioner(options => options.ProvisionStreams = true)
                .EnsureStreamsAsync(TestContext.Current.CancellationToken));

        Assert.Equal(
            $"NATS stream provider '{ProviderName}': stream '{EventStream}' can't be updated: Permissions violation.",
            exception.Message);
        Assert.Same(cause, exception.InnerException);
    }

    /// <summary>
    /// With provisioning on, every request, the writes included, is cancelled by the token of the start.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningPassesTheCancellationTokenToTheClient()
    {
        using var cancellation = new CancellationTokenSource();

        await CreateProvisioner(options => options.ProvisionStreams = true).EnsureStreamsAsync(cancellation.Token);

        Assert.Equal(4, _client.Tokens.Count);
        Assert.All(_client.Tokens, token => Assert.Equal(cancellation.Token, token));
    }

    /// <summary>
    /// With provisioning on, created and updated streams are logged, with the provider, the stream, and the subject.
    /// </summary>
    /// <returns>A task that completes when the test is done.</returns>
    [Fact]
    public async Task ProvisioningLogsCreatedAndUpdatedStreams()
    {
        _client.Add(new StreamConfig(DeadLetterStream, ["other.>"]));

        await CreateProvisioner(options => options.ProvisionStreams = true)
            .EnsureStreamsAsync(TestContext.Current.CancellationToken);

        Assert.Collection(
            _logger.Entries,
            entry =>
            {
                AssertStreamLogged(entry, EventStream, EventSubject);
                Assert.Equal(23, entry.EventId.Id);
            },
            entry =>
            {
                AssertStreamLogged(entry, DeadLetterStream, DeadLetterSubject);
                Assert.Equal(24, entry.EventId.Id);
            });
    }

    private static void AssertProvisioned(StreamConfig config, string streamName, string subject, TimeSpan duplicateWindow)
    {
        Assert.Equal(streamName, config.Name);
        Assert.Equal([subject], config.Subjects);
        Assert.Equal(StreamConfigStorage.File, config.Storage);
        Assert.Equal(StreamConfigRetention.Limits, config.Retention);
        Assert.Equal(duplicateWindow, config.DuplicateWindow);
    }

    private static StreamConfig CreateStreamConfig(string streamName, string subject) =>
        new(streamName, [subject])
        {
            Storage = StreamConfigStorage.File,
            Retention = StreamConfigRetention.Limits,
            DuplicateWindow = NatsStreamOptions.DefaultDuplicateWindow,
        };

    private static void AssertStreamLogged(FakeLogger<NatsStreamProvisioner>.LogEntry entry, string streamName, string subject)
    {
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.Equal(ProviderName, entry.Properties["ProviderName"]);
        Assert.Equal(streamName, entry.Properties["StreamName"]);
        Assert.Equal(subject, entry.Properties["Subject"]);
    }

    /// <summary>
    /// Adds both streams as the provider would provision them with the default options.
    /// </summary>
    private void AddBothStreams()
    {
        _client.Add(CreateStreamConfig(EventStream, EventSubject));
        _client.Add(CreateStreamConfig(DeadLetterStream, DeadLetterSubject));
    }

    private NatsStreamProvisioner CreateProvisioner(Action<NatsStreamOptions>? configure = null)
    {
        var options = new NatsStreamOptions();
        configure?.Invoke(options);
        return new(ProviderName, options, _client, _logger);
    }
}
