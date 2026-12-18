// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Configuration;

using System.Globalization;
using System.Text;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Microsoft.Extensions.Options;

/// <summary>
/// Validates <see cref="NatsStreamOptions"/>.
/// </summary>
/// <remarks>
/// Every broken rule is reported, not only the first. Each failure reads
/// <c>NATS stream provider '{name}': {Property} '{value}' {reason}.</c>, for example
/// <c>NATS stream provider 'default': ConsumerPrefix 'a.b' contains '.'.</c>.
/// </remarks>
internal sealed class NatsStreamOptionsValidator : IValidateOptions<NatsStreamOptions>
{
    /// <summary>
    /// The provider name in messages for unnamed options.
    /// </summary>
    internal const string DefaultProviderName = "default";

    /// <summary>
    /// The token that matches exactly one token.
    /// </summary>
    private const string SingleTokenWildcard = "*";

    /// <summary>
    /// The token that matches one or more tokens; only allowed as the last token.
    /// </summary>
    private const string MultiTokenWildcard = ">";

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    public ValidateOptionsResult Validate(string? name, NatsStreamOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var failures = new Failures(string.IsNullOrEmpty(name) ? DefaultProviderName : name);

        ValidateStreamNames(failures, options);
        ValidateSubjects(failures, options);
        ValidatePartitionsAndConsumers(failures, options);
        ValidateDelivery(failures, options);

        if (options.DuplicateWindow <= TimeSpan.Zero)
        {
            failures.Add(nameof(options.DuplicateWindow), Format(options.DuplicateWindow), "must be greater than zero");
        }

        return failures.Build();
    }

    private static void ValidateStreamNames(Failures failures, NatsStreamOptions options)
    {
        var streamNameValid = failures.AddIfInvalid(
            nameof(options.StreamName),
            options.StreamName,
            static value => NatsName.GetViolation(value));
        var deadLetterStreamNameValid = failures.AddIfInvalid(
            nameof(options.DeadLetterStreamName),
            options.DeadLetterStreamName,
            static value => NatsName.GetViolation(value));

        if (streamNameValid
            && deadLetterStreamNameValid
            && string.Equals(options.StreamName, options.DeadLetterStreamName, StringComparison.Ordinal))
        {
            failures.Add(
                nameof(options.DeadLetterStreamName),
                options.DeadLetterStreamName,
                $"must differ from {nameof(options.StreamName)}");
        }
    }

    private static void ValidateSubjects(Failures failures, NatsStreamOptions options)
    {
        var subjectPrefixValid = failures.AddIfInvalid(
            nameof(options.SubjectPrefix),
            options.SubjectPrefix,
            static value => GetSubjectViolation(value));
        var deadLetterSubjectPrefixValid = failures.AddIfInvalid(
            nameof(options.DeadLetterSubjectPrefix),
            options.DeadLetterSubjectPrefix,
            static value => GetSubjectViolation(value));

        if (subjectPrefixValid
            && deadLetterSubjectPrefixValid
            && Overlap(options.SubjectPrefix, options.DeadLetterSubjectPrefix))
        {
            failures.Add(
                nameof(options.DeadLetterSubjectPrefix),
                options.DeadLetterSubjectPrefix,
                $"overlaps {nameof(options.SubjectPrefix)} '{options.SubjectPrefix}'");
        }

        failures.AddIfInvalid(
            nameof(options.TypePrefix),
            options.TypePrefix,
            static value => NatsSubjectBuilder.GetTypePrefixViolation(value));

        if (options.AdditionalFilter is not null)
        {
            var violation = GetFilterViolation(options.AdditionalFilter);
            if (violation is not null)
            {
                failures.Add(nameof(options.AdditionalFilter), options.AdditionalFilter, violation);
            }
        }
    }

    private static void ValidatePartitionsAndConsumers(Failures failures, NatsStreamOptions options)
    {
        var partitionCountValid = options.PartitionCount is >= NatsStreamOptions.MinPartitionCount
            and <= NatsStreamOptions.MaxPartitionCount;
        if (!partitionCountValid)
        {
            failures.Add(
                nameof(options.PartitionCount),
                Format(options.PartitionCount),
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"must be between {NatsStreamOptions.MinPartitionCount} and {NatsStreamOptions.MaxPartitionCount}"));
        }

        var consumerPrefixValid = failures.AddIfInvalid(
            nameof(options.ConsumerPrefix),
            options.ConsumerPrefix,
            static value => value.Length == 0 ? null : NatsName.GetViolation(value));

        if (partitionCountValid && consumerPrefixValid)
        {
            var lastPartition = options.PartitionCount - 1;
            var longestConsumerName = NatsConsumerName.Create(options.ConsumerPrefix, lastPartition);
            if (Encoding.UTF8.GetByteCount(longestConsumerName) > NatsName.MaxLength)
            {
                failures.Add(
                    nameof(options.ConsumerPrefix),
                    options.ConsumerPrefix,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"makes the consumer name of partition {lastPartition} longer than {NatsName.MaxLength} UTF-8 bytes"));
            }
        }
    }

    private static void ValidateDelivery(Failures failures, NatsStreamOptions options)
    {
        var maxDeliverValid = options.MaxDeliver >= 1;
        if (!maxDeliverValid)
        {
            failures.Add(nameof(options.MaxDeliver), Format(options.MaxDeliver), "must be at least 1");
        }

        if (options.BackOff is null)
        {
            failures.Add(nameof(options.BackOff), value: null, "must not be null");
        }
        else
        {
            var backOff = string.Join(", ", options.BackOff.Select(Format));
            if (options.BackOff.Any(delay => delay <= TimeSpan.Zero))
            {
                failures.Add(nameof(options.BackOff), backOff, "has an entry that is not greater than zero");
            }

            if (maxDeliverValid && options.BackOff.Count >= options.MaxDeliver)
            {
                failures.Add(
                    nameof(options.BackOff),
                    backOff,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"has {options.BackOff.Count} entries, but must have fewer than {nameof(options.MaxDeliver)} ({options.MaxDeliver})"));
            }
        }

        if (options.AckWait <= TimeSpan.Zero)
        {
            failures.Add(nameof(options.AckWait), Format(options.AckWait), "must be greater than zero");
        }

        var maxAckPendingValid = options.MaxAckPending >= 1;
        if (!maxAckPendingValid)
        {
            failures.Add(nameof(options.MaxAckPending), Format(options.MaxAckPending), "must be at least 1");
        }

        if (options.FetchBatchSize < 1)
        {
            failures.Add(nameof(options.FetchBatchSize), Format(options.FetchBatchSize), "must be at least 1");
        }
        else if (maxAckPendingValid && options.FetchBatchSize > options.MaxAckPending)
        {
            failures.Add(
                nameof(options.FetchBatchSize),
                Format(options.FetchBatchSize),
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"must not be greater than {nameof(options.MaxAckPending)} ({options.MaxAckPending})"));
        }
    }

    private static string? GetSubjectViolation(string value)
    {
        var violation = SubjectToken.GetSubjectViolation(value);
        return violation is null ? null : $"has a token that {violation}";
    }

    /// <summary>
    /// Describes why a consumer filter is invalid: every token must be a valid subject token or <c>*</c>, and
    /// <c>&gt;</c> is allowed only as the whole last token.
    /// </summary>
    /// <param name="filter">The filter.</param>
    /// <returns>The reason, or <see langword="null"/> if the filter is valid.</returns>
    private static string? GetFilterViolation(string filter)
    {
        var tokens = filter.Split(SubjectToken.Separator);
        for (var i = 0; i < tokens.Length; i++)
        {
            var token = tokens[i];
            if (token == SingleTokenWildcard || (token == MultiTokenWildcard && i == tokens.Length - 1))
            {
                continue;
            }

            if (token == MultiTokenWildcard)
            {
                return $"may use '{MultiTokenWildcard}' only as its last token";
            }

            var violation = SubjectToken.GetViolation(token);
            if (violation is not null)
            {
                return $"has a token that {violation}";
            }
        }

        return null;
    }

    /// <summary>
    /// Returns whether two subject prefixes overlap: they are equal, or one is a token prefix of the other.
    /// </summary>
    private static bool Overlap(string first, string second) =>
        string.Equals(first, second, StringComparison.Ordinal)
        || IsTokenPrefix(first, second)
        || IsTokenPrefix(second, first);

    private static bool IsTokenPrefix(string prefix, string value) =>
        value.Length > prefix.Length
        && value[prefix.Length] == SubjectToken.Separator
        && value.StartsWith(prefix, StringComparison.Ordinal);

    private static string Format(int value) => value.ToString(CultureInfo.InvariantCulture);

    private static string Format(TimeSpan value) => value.ToString("c", CultureInfo.InvariantCulture);

    /// <summary>
    /// Collects the failures of one provider's options.
    /// </summary>
    private sealed class Failures(string providerName)
    {
        private readonly ValidateOptionsResultBuilder _builder = new();

        /// <summary>
        /// Adds a failure.
        /// </summary>
        /// <param name="propertyName">The property name.</param>
        /// <param name="value">The value, or <see langword="null"/>.</param>
        /// <param name="reason">Why the value is invalid.</param>
        public void Add(string propertyName, string? value, string reason)
        {
            var shownValue = value is null ? string.Empty : $" '{value}'";
            _builder.AddError($"NATS stream provider '{providerName}': {propertyName}{shownValue} {reason}.");
        }

        /// <summary>
        /// Adds a failure if a string value is <see langword="null"/> or has a violation.
        /// </summary>
        /// <param name="propertyName">The property name.</param>
        /// <param name="value">The value.</param>
        /// <param name="getViolation">Describes why a non-null value is invalid, or returns
        /// <see langword="null"/>.</param>
        /// <returns><see langword="true"/> if the value is valid.</returns>
        public bool AddIfInvalid(string propertyName, string? value, Func<string, string?> getViolation)
        {
            if (value is null)
            {
                Add(propertyName, value: null, "must not be null");
                return false;
            }

            var violation = getViolation(value);
            if (violation is not null)
            {
                Add(propertyName, value, violation);
                return false;
            }

            return true;
        }

        /// <summary>
        /// Builds the result.
        /// </summary>
        /// <returns>The failures, or <see cref="ValidateOptionsResult.Success"/> if there are none.</returns>
        public ValidateOptionsResult Build() => _builder.Build();
    }
}
