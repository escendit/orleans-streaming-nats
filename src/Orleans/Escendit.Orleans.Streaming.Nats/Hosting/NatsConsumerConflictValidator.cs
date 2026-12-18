// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Hosting;

using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Diagnostics;
using global::Orleans;
using global::Orleans.Runtime;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Stops a silo from starting when two of its NATS stream providers would bind the same durable consumers.
/// </summary>
/// <remarks>
/// <para>
/// A consumer is named after <see cref="NatsStreamOptions.ConsumerPrefix"/> and the partition only. Two providers with
/// the same <see cref="NatsStreamOptions.StreamName"/> and the same prefix would bind the same consumers, and NATS
/// would split the messages between them. Partition numbers are digits only, so different prefixes never name the
/// same consumer.
/// </para>
/// <para>
/// Only silos register the check: a client creates no consumers. The check doesn't compare connections, so two
/// providers on different NATS servers need different prefixes too.
/// </para>
/// <para>
/// A provider with an empty <see cref="NatsStreamOptions.ConsumerPrefix"/> doesn't stop the silo, but it's logged as
/// a warning: another service that uses the same stream without a prefix binds the same consumers, and the two
/// services split the events instead of each getting all of them.
/// </para>
/// </remarks>
internal sealed class NatsConsumerConflictValidator : IConfigurationValidator
{
    private readonly IEnumerable<NatsStreamProviderRegistration> _registrations;
    private readonly IOptionsMonitor<NatsStreamOptions> _options;
    private readonly ILogger<NatsConsumerConflictValidator> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsConsumerConflictValidator"/> class.
    /// </summary>
    /// <param name="registrations">The NATS stream providers of the silo.</param>
    /// <param name="options">The named options of the providers.</param>
    /// <param name="logger">Logs the providers without a consumer prefix.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public NatsConsumerConflictValidator(
        IEnumerable<NatsStreamProviderRegistration> registrations,
        IOptionsMonitor<NatsStreamOptions> options,
        ILogger<NatsConsumerConflictValidator> logger)
    {
        ArgumentNullException.ThrowIfNull(registrations);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _registrations = registrations;
        _options = options;
        _logger = logger;
    }

    /// <inheritdoc />
    /// <exception cref="OrleansConfigurationException">Two or more providers share durable consumers.</exception>
    public void ValidateConfiguration()
    {
        var providers = _registrations
            .Select(registration => registration.Name)
            .Distinct(StringComparer.Ordinal)
            .Select(name => (Name: name, Options: _options.Get(name)))
            .ToList();

        foreach (var (name, options) in providers.Where(provider => provider.Options.ConsumerPrefix.Length == 0))
        {
            _logger.EmptyConsumerPrefix(name, options.StreamName);
        }

        var conflicts = providers
            .GroupBy(provider => (provider.Options.StreamName, provider.Options.ConsumerPrefix))
            .Where(group => group.Skip(1).Any())
            .Select(group =>
                $"NATS stream providers {string.Join(", ", group.Select(provider => $"'{provider.Name}'"))} share the "
                + $"durable consumers of stream '{group.Key.StreamName}' (ConsumerPrefix '{group.Key.ConsumerPrefix}'). "
                + "Configure a different ConsumerPrefix for each provider.")
            .ToList();

        if (conflicts.Count > 0)
        {
            throw new OrleansConfigurationException(string.Join(Environment.NewLine, conflicts));
        }
    }
}
