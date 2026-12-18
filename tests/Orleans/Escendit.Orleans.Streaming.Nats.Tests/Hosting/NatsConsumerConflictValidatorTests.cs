// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Hosting;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Hosting;
using global::Orleans.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;

/// <summary>
/// Tests for <see cref="NatsConsumerConflictValidator"/>: the startup warning about an empty consumer prefix.
/// </summary>
public sealed class NatsConsumerConflictValidatorTests : IAsyncDisposable
{
    private const string ProviderName = "nats";
    private const string OtherProviderName = "other";

    private readonly FakeLogger<NatsConsumerConflictValidator> _logger = new();
    private readonly ServiceCollection _services = new();
    private ServiceProvider? _provider;

    /// <summary>
    /// Disposes the service provider.
    /// </summary>
    /// <returns>A task that completes when the provider is disposed.</returns>
    public async ValueTask DisposeAsync()
    {
        if (_provider is not null)
        {
            await _provider.DisposeAsync();
        }
    }

    /// <summary>
    /// A provider with an empty consumer prefix starts, with a warning that services sharing its consumer names split
    /// its events. The warning names the provider and the stream.
    /// </summary>
    [Fact]
    public void EmptyConsumerPrefixLogsWarning()
    {
        var validator = CreateValidator((ProviderName, string.Empty));

        validator.ValidateConfiguration();

        var entry = Assert.Single(_logger.Entries);
        Assert.Equal(LogLevel.Warning, entry.Level);
        Assert.Equal(21, entry.EventId.Id);
        Assert.Equal(ProviderName, entry.Properties["ProviderName"]);
        Assert.Equal(NatsStreamOptions.DefaultStreamName, entry.Properties["StreamName"]);
        Assert.Contains("split", entry.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A provider with a consumer prefix logs nothing.
    /// </summary>
    [Fact]
    public void NonEmptyConsumerPrefixLogsNothing()
    {
        var validator = CreateValidator((ProviderName, ProviderName), (OtherProviderName, OtherProviderName));

        validator.ValidateConfiguration();

        Assert.Empty(_logger.Entries);
    }

    /// <summary>
    /// Each provider with an empty consumer prefix gets its own warning.
    /// </summary>
    [Fact]
    public void EachProviderWithEmptyPrefixIsWarnedOnce()
    {
        var validator = CreateValidator((ProviderName, string.Empty), (OtherProviderName, OtherProviderName));

        validator.ValidateConfiguration();

        var entry = Assert.Single(_logger.Entries);
        Assert.Equal(ProviderName, entry.Properties["ProviderName"]);
    }

    /// <summary>
    /// The warning doesn't replace the conflict check: two providers with the same empty prefix on one stream still
    /// stop the silo.
    /// </summary>
    [Fact]
    public void EmptyPrefixWarningDoesNotStopConflictCheck()
    {
        var validator = CreateValidator((ProviderName, string.Empty), (OtherProviderName, string.Empty));

        Assert.Throws<OrleansConfigurationException>(validator.ValidateConfiguration);
        Assert.Equal(2, _logger.Entries.Count);
    }

    private NatsConsumerConflictValidator CreateValidator(params (string Name, string ConsumerPrefix)[] providers)
    {
        _services.AddOptions();
        foreach (var (name, consumerPrefix) in providers)
        {
            _services.Configure<NatsStreamOptions>(name, options => options.ConsumerPrefix = consumerPrefix);
        }

        _provider = _services.BuildServiceProvider();
        return new(
            [.. providers.Select(provider => new NatsStreamProviderRegistration(provider.Name))],
            _provider.GetRequiredService<IOptionsMonitor<NatsStreamOptions>>(),
            _logger);
    }
}
