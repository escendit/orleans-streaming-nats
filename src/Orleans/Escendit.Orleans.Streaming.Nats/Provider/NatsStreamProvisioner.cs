// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using global::Orleans.Runtime;
using Microsoft.Extensions.Logging;
using NATS.Client.JetStream.Models;

/// <summary>
/// Verifies or provisions the two JetStream streams of a provider: the event stream
/// (<see cref="NatsStreamOptions.StreamName"/>), which must capture <c>{SubjectPrefix}.&gt;</c>, and the dead-letter
/// stream (<see cref="NatsStreamOptions.DeadLetterStreamName"/>), which must capture
/// <c>{DeadLetterSubjectPrefix}.&gt;</c>.
/// </summary>
/// <remarks>
/// <para>
/// With <see cref="NatsStreamOptions.ProvisionStreams"/> off, the streams are only verified: each must exist, and one
/// of its subjects must cover the expected subject (<see cref="NatsSubjectFilter.Covers"/>), so <c>events.&gt;</c>,
/// <c>*.&gt;</c>, and <c>&gt;</c> all capture <c>events.&gt;</c>. A stream is never created or changed.
/// </para>
/// <para>
/// With <see cref="NatsStreamOptions.ProvisionStreams"/> on, a missing stream is created with the subject, file storage
/// (<see cref="ProvisionedStorage"/>), limits retention (<see cref="ProvisionedRetention"/>), and
/// <see cref="NatsStreamOptions.DuplicateWindow"/>. An existing stream is merged, not replaced: its other settings and
/// subjects stay as an operator chose them, the subject is added if none of its subjects covers it, and the duplicate
/// window is set. It's updated only if one of these changes.
/// </para>
/// <para>
/// When a stream can't be merged, it's verified instead, and used as it is if it captures the subject, with a warning.
/// That's the case when its storage or retention differs (NATS can't change those on an existing stream), or when a
/// create or update fails, for example because the connection lacks the permission. Other providers or silos can
/// provision the same stream at the same time, so after a failed create or a successful update the stream is read
/// again: a stream that another writer created is merged, and a subject that another writer's update dropped is added
/// again, up to <see cref="MaxWriteAttempts"/> writes.
/// </para>
/// <para>
/// The problems of both streams are collected, and reported together in one
/// <see cref="OrleansConfigurationException"/>, one line per stream. A stream that can't be read at all, for example
/// because the server is unreachable or the connection lacks the permission, stops at once.
/// </para>
/// </remarks>
internal sealed class NatsStreamProvisioner
{
    /// <summary>
    /// The storage of the streams the provider creates.
    /// </summary>
    internal const StreamConfigStorage ProvisionedStorage = StreamConfigStorage.File;

    /// <summary>
    /// The retention of the streams the provider creates.
    /// </summary>
    internal const StreamConfigRetention ProvisionedRetention = StreamConfigRetention.Limits;

    /// <summary>
    /// The number of times a stream is created or updated before the provider gives up, when other writers keep
    /// changing it.
    /// </summary>
    internal const int MaxWriteAttempts = 3;

    private readonly string _providerName;
    private readonly NatsStreamOptions _options;
    private readonly INatsJetStreamStreamClient _client;
    private readonly ILogger _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamProvisioner"/> class.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="options">The options of the provider.</param>
    /// <param name="client">Reads, creates, and updates the streams.</param>
    /// <param name="logger">Logs the verified streams.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="providerName"/> is empty or white space only.</exception>
    public NatsStreamProvisioner(
        string providerName,
        NatsStreamOptions options,
        INatsJetStreamStreamClient client,
        ILogger<NatsStreamProvisioner> logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(providerName);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(logger);

        _providerName = providerName;
        _options = options;
        _client = client;
        _logger = logger;
    }

    /// <summary>
    /// Verifies or provisions the streams.
    /// </summary>
    /// <param name="cancellationToken">Cancels the requests.</param>
    /// <returns>A task that completes when both streams are usable.</returns>
    /// <exception cref="OrleansConfigurationException">A stream is missing, doesn't capture its subject, or can't be
    /// read.</exception>
    public async Task EnsureStreamsAsync(CancellationToken cancellationToken)
    {
        var failures = new List<string>();
        foreach (var (streamName, subject) in GetExpectedStreams())
        {
            var failure = await EnsureStreamAsync(streamName, subject, cancellationToken);
            if (failure is not null)
            {
                failures.Add(FormatFailure(streamName, failure));
            }
        }

        if (failures.Count > 0)
        {
            throw new OrleansConfigurationException(string.Join(Environment.NewLine, failures));
        }
    }

    private static string FormatImmutableSetting<T>(string setting, T actual, T expected)
        where T : struct, Enum =>
        $"it has the {setting} '{actual}', but the provider provisions '{expected}', and NATS can't change that on an "
        + "existing stream";

    private static bool Captures(StreamConfig config, string streamName, string subject) =>
        GetSubjects(config, streamName).Any(filter => NatsSubjectFilter.Covers(filter, subject));

    private static string FormatSubjects(StreamConfig config, string streamName) =>
        string.Join(", ", GetSubjects(config, streamName).Select(subject => $"'{subject}'"));

    /// <summary>
    /// Gets the subjects of a stream. A stream without subjects captures its own name, like the NATS server does.
    /// </summary>
    private static IReadOnlyCollection<string> GetSubjects(StreamConfig config, string streamName) =>
        config.Subjects is { Count: > 0 } subjects ? [.. subjects] : [streamName];

    private static string? GetImmutableSettingMismatch(StreamConfig config)
    {
        if (config.Storage != ProvisionedStorage)
        {
            return FormatImmutableSetting("storage", config.Storage, ProvisionedStorage);
        }

        return config.Retention != ProvisionedRetention
            ? FormatImmutableSetting("retention", config.Retention, ProvisionedRetention)
            : null;
    }

    private static async Task<Exception?> TryWriteAsync(Func<ValueTask> write)
    {
        try
        {
            await write();
            return null;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            return exception;
        }
    }

    private (string StreamName, string Subject)[] GetExpectedStreams() =>
    [
        (_options.StreamName, $"{_options.SubjectPrefix}.{NatsConsumerFilter.FullWildcard}"),
        (_options.DeadLetterStreamName, $"{_options.DeadLetterSubjectPrefix}.{NatsConsumerFilter.FullWildcard}"),
    ];

    private async Task<string?> EnsureStreamAsync(string streamName, string subject, CancellationToken cancellationToken)
    {
        var config = await GetStreamConfigAsync(streamName, cancellationToken);
        return _options.ProvisionStreams
            ? await ProvisionStreamAsync(streamName, subject, config, cancellationToken)
            : VerifyStream(streamName, subject, config);
    }

    private string? VerifyStream(string streamName, string subject, StreamConfig? config)
    {
        if (config is null)
        {
            return $"doesn't exist. Create it with the subject '{subject}', or set "
                + $"{nameof(NatsStreamOptions.ProvisionStreams)} to let the provider create it.";
        }

        if (!Captures(config, streamName, subject))
        {
            return $"doesn't capture the subject '{subject}' (its subjects: {FormatSubjects(config, streamName)}). "
                + $"Add the subject to the stream, or set {nameof(NatsStreamOptions.ProvisionStreams)} to let the "
                + "provider add it.";
        }

        _logger.StreamVerified(_providerName, streamName, subject);
        return null;
    }

    private async Task<string?> ProvisionStreamAsync(
        string streamName,
        string subject,
        StreamConfig? config,
        CancellationToken cancellationToken)
    {
        Exception? failure = null;
        var action = string.Empty;
        for (var attempt = 1; attempt <= MaxWriteAttempts; attempt++)
        {
            if (config is null)
            {
                action = "created";
                var created = CreateStreamConfig(streamName, subject);
                failure = await TryWriteAsync(() => _client.CreateStreamAsync(created, cancellationToken));
                if (failure is null)
                {
                    // A create either makes this stream or finds an identical one, so there's nothing to read again.
                    _logger.StreamCreated(_providerName, streamName, subject);
                    return null;
                }
            }
            else
            {
                if (TryUseWithoutUpdate(streamName, subject, config, out var outcome))
                {
                    return outcome;
                }

                action = "updated";
                var merged = Merge(streamName, subject, config);
                failure = await TryWriteAsync(() => _client.UpdateStreamAsync(merged, cancellationToken));
            }

            // Another writer may have created or updated the stream: read what the server has now.
            config = await GetStreamConfigAsync(streamName, cancellationToken);
            if (config is not null && Captures(config, streamName, subject))
            {
                LogWritten(streamName, subject, failure);
                return null;
            }
        }

        if (failure is not null)
        {
            throw new OrleansConfigurationException(
                FormatFailure(streamName, $"can't be {action}: {failure.Message}"),
                failure);
        }

        return $"still doesn't capture the subject '{subject}' after {MaxWriteAttempts} updates: something else keeps "
            + "updating the stream.";
    }

    private StreamConfig CreateStreamConfig(string streamName, string subject) =>
        new(streamName, [subject])
        {
            Storage = ProvisionedStorage,
            Retention = ProvisionedRetention,
            DuplicateWindow = _options.DuplicateWindow,
        };

    /// <summary>
    /// Merges the provider's settings into an existing stream: every other setting and subject the operator chose is
    /// kept, the subject is added if none of the stream's subjects covers it, and the duplicate window is set.
    /// </summary>
    private StreamConfig Merge(string streamName, string subject, StreamConfig config) =>
        config with
        {
            Subjects = Captures(config, streamName, subject)
                ? config.Subjects
                : [.. GetSubjects(config, streamName), subject],
            DuplicateWindow = _options.DuplicateWindow,
        };

    /// <summary>
    /// Decides about an existing stream without writing to it: one that can't be merged is verified, and one that
    /// already has the provider's settings is used as it is.
    /// </summary>
    /// <returns><see langword="true"/> if the stream needs no update; <paramref name="failure"/> then says why it
    /// can't be used, or is <see langword="null"/> if it can.</returns>
    private bool TryUseWithoutUpdate(string streamName, string subject, StreamConfig config, out string? failure)
    {
        if (GetImmutableSettingMismatch(config) is { } mismatch)
        {
            failure = UseUnmergedStream(streamName, subject, config, mismatch);
            return true;
        }

        failure = null;
        if (!Captures(config, streamName, subject) || config.DuplicateWindow != _options.DuplicateWindow)
        {
            return false;
        }

        _logger.StreamVerified(_providerName, streamName, subject);
        return true;
    }

    private void LogWritten(string streamName, string subject, Exception? failure)
    {
        if (failure is null)
        {
            _logger.StreamUpdated(_providerName, streamName, subject);
        }
        else
        {
            _logger.StreamNotMerged(_providerName, streamName, subject, failure.Message);
        }
    }

    private string? UseUnmergedStream(string streamName, string subject, StreamConfig config, string reason)
    {
        if (!Captures(config, streamName, subject))
        {
            return $"doesn't capture the subject '{subject}' (its subjects: {FormatSubjects(config, streamName)}), and "
                + $"can't be merged: {reason}. Add the subject to the stream, or recreate it.";
        }

        _logger.StreamNotMerged(_providerName, streamName, subject, reason);
        return null;
    }

    private async Task<StreamConfig?> GetStreamConfigAsync(string streamName, CancellationToken cancellationToken)
    {
        try
        {
            return await _client.GetStreamConfigAsync(streamName, cancellationToken);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            throw new OrleansConfigurationException(
                FormatFailure(streamName, $"can't be checked: {exception.Message}"),
                exception);
        }
    }

    private string FormatFailure(string streamName, string failure) =>
        $"NATS stream provider '{_providerName}': stream '{streamName}' {failure}";
}
