// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using System.Globalization;
using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// Builds the NATS subject of a CloudEvent:
/// <c>{SubjectPrefix}.{partition}.{organization}.{domain}.{entity}.{event}.v{major}.{subject}</c>.
/// </summary>
/// <remarks>
/// <para>
/// <c>{domain}.{entity}.{event}.v{major}</c> is the CloudEvent <c>type</c> without <see cref="TypePrefix"/>, and
/// <c>{partition}</c> is <see cref="Fnv1a32.Partition(string, int)"/> of the <c>partitionkey</c> extension. For
/// example, <c>com.escendit.sales.order.placed.v1</c> with organization <c>org-01</c>, subject
/// <c>order-12345</c>, and partition key <c>org-01/sales/order/order-12345</c> maps to
/// <c>events.6.org-01.sales.order.placed.v1.order-12345</c>.
/// </para>
/// <para>
/// Every token must be a valid <see cref="SubjectToken"/>, so a value can never add tokens to the subject or turn it
/// into a wildcard.
/// </para>
/// </remarks>
internal sealed class NatsSubjectBuilder
{
    /// <summary>
    /// The default subject prefix.
    /// </summary>
    public const string DefaultSubjectPrefix = "events";

    /// <summary>
    /// The default partition count.
    /// </summary>
    public const int DefaultPartitionCount = 32;

    /// <summary>
    /// The default type prefix.
    /// </summary>
    public const string DefaultTypePrefix = "com.escendit.";

    /// <summary>
    /// The number of tokens in a type without its prefix: <c>{domain}.{entity}.{event}.v{major}</c>.
    /// </summary>
    private const int TypeTokenCount = 4;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsSubjectBuilder"/> class.
    /// </summary>
    /// <param name="subjectPrefix">The subject prefix: one or more <c>.</c>-separated subject tokens.</param>
    /// <param name="partitionCount">The number of partitions. Must be at least 1.</param>
    /// <param name="typePrefix">The prefix every CloudEvent <c>type</c> must start with. Must end with <c>.</c>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="subjectPrefix"/> or <paramref name="typePrefix"/> is
    /// <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="subjectPrefix"/> or <paramref name="typePrefix"/> is
    /// invalid.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="partitionCount"/> is less than 1.</exception>
    public NatsSubjectBuilder(
        string subjectPrefix = DefaultSubjectPrefix,
        int partitionCount = DefaultPartitionCount,
        string typePrefix = DefaultTypePrefix)
    {
        SubjectToken.ThrowIfInvalidSubject(subjectPrefix);
        ArgumentOutOfRangeException.ThrowIfLessThan(partitionCount, 1);
        ThrowIfInvalidTypePrefix(typePrefix);

        SubjectPrefix = subjectPrefix;
        PartitionCount = partitionCount;
        TypePrefix = typePrefix;
    }

    /// <summary>
    /// Gets the subject prefix.
    /// </summary>
    /// <value>The first token or tokens of every subject, for example <c>events</c>.</value>
    public string SubjectPrefix { get; }

    /// <summary>
    /// Gets the partition count.
    /// </summary>
    /// <value>The number of partitions; partitions are in the range <c>[0, PartitionCount)</c>.</value>
    public int PartitionCount { get; }

    /// <summary>
    /// Gets the type prefix.
    /// </summary>
    /// <value>The prefix every CloudEvent <c>type</c> must start with, for example <c>com.escendit.</c>.</value>
    public string TypePrefix { get; }

    /// <summary>
    /// Builds the NATS subject of a CloudEvent from its <c>type</c>, <c>subject</c>, and the <c>organization</c> and
    /// <c>partitionkey</c> extensions.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <returns>The NATS subject.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="cloudEvent"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A required attribute is missing or not a string, or a value is invalid
    /// (see <see cref="Build(string, string, string, string)"/>).</exception>
    public string Build(CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);

        return Build(
            GetRequiredString(cloudEvent, cloudEvent.SpecVersion.TypeAttribute.Name),
            GetRequiredString(cloudEvent, CloudEventAttributes.Organization),
            GetRequiredString(cloudEvent, cloudEvent.SpecVersion.SubjectAttribute.Name),
            GetRequiredString(cloudEvent, CloudEventAttributes.PartitionKey));
    }

    /// <summary>
    /// Builds a NATS subject from the values of the CloudEvent attributes it is made of.
    /// </summary>
    /// <param name="type">The CloudEvent <c>type</c>: <see cref="TypePrefix"/> followed by
    /// <c>{domain}.{entity}.{event}.v{major}</c>, where <c>{major}</c> is an ASCII number
    /// without leading zeros, such as <c>0</c>, <c>1</c>, or <c>12</c>.</param>
    /// <param name="organization">The <c>organization</c> extension: a single subject token.</param>
    /// <param name="subject">The CloudEvent <c>subject</c> (the aggregate ID): a single subject token.</param>
    /// <param name="partitionKey">The <c>partitionkey</c> extension.</param>
    /// <returns>The NATS subject.</returns>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="type"/>, <paramref name="organization"/>, or
    /// <paramref name="subject"/> is invalid.</exception>
    public string Build(string type, string organization, string subject, string partitionKey)
    {
        ArgumentNullException.ThrowIfNull(type);
        ArgumentNullException.ThrowIfNull(organization);
        ArgumentNullException.ThrowIfNull(subject);
        ArgumentNullException.ThrowIfNull(partitionKey);

        var eventType = GetEventType(type);
        SubjectToken.ThrowIfInvalid(organization);
        SubjectToken.ThrowIfInvalid(subject);
        var partition = Fnv1a32.Partition(partitionKey, PartitionCount);

        return string.Create(
            CultureInfo.InvariantCulture,
            $"{SubjectPrefix}.{partition}.{organization}.{eventType}.{subject}");
    }

    /// <summary>
    /// Describes why a type prefix is invalid.
    /// </summary>
    /// <param name="typePrefix">The type prefix.</param>
    /// <returns>The reason, such as <c>must end with '.'</c> or <c>has a token that is empty</c>, or
    /// <see langword="null"/> if the type prefix is one or more valid subject tokens followed by <c>.</c>.</returns>
    internal static string? GetTypePrefixViolation(string typePrefix)
    {
        if (!typePrefix.EndsWith(SubjectToken.Separator))
        {
            return "must end with '.'";
        }

        var violation = SubjectToken.GetSubjectViolation(typePrefix.AsSpan()[..^1]);
        return violation is null ? null : $"has a token that {violation}";
    }

    private static void ThrowIfInvalidTypePrefix(string typePrefix)
    {
        ArgumentNullException.ThrowIfNull(typePrefix);

        var violation = GetTypePrefixViolation(typePrefix);
        if (violation is not null)
        {
            throw new ArgumentException($"Type prefix '{typePrefix}' {violation}.", nameof(typePrefix));
        }
    }

    private static string GetRequiredString(CloudEvent cloudEvent, string attributeName) =>
        cloudEvent[attributeName] switch
        {
            string value => value,
            null => throw new ArgumentException(
                $"CloudEvent attribute '{attributeName}' is required.",
                nameof(cloudEvent)),
            _ => throw new ArgumentException(
                $"CloudEvent attribute '{attributeName}' must be a string.",
                nameof(cloudEvent)),
        };

    private static bool IsMajorVersion(ReadOnlySpan<char> token)
    {
        // A single number: no leading zeros, so 'v1' and 'v01' can't name the same version with different subjects.
        if (token.Length < 2 || token[0] != 'v' || (token[1] == '0' && token.Length > 2))
        {
            return false;
        }

        foreach (var c in token[1..])
        {
            if (!char.IsAsciiDigit(c))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Returns the type without <see cref="TypePrefix"/>, after checking that it is
    /// <c>{domain}.{entity}.{event}.v{major}</c>.
    /// </summary>
    /// <param name="type">The CloudEvent <c>type</c>.</param>
    /// <returns>The type without <see cref="TypePrefix"/>, for example <c>sales.order.placed.v1</c>.</returns>
    /// <exception cref="ArgumentException"><paramref name="type"/> is invalid.</exception>
    private ReadOnlySpan<char> GetEventType(string type)
    {
        if (!type.StartsWith(TypePrefix, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"CloudEvent type '{type}' does not start with the type prefix '{TypePrefix}'.",
                nameof(type));
        }

        var eventType = type.AsSpan(TypePrefix.Length);

        // One more slot than needed: a type with too many tokens fills it, so the count shows the excess.
        Span<Range> tokens = stackalloc Range[TypeTokenCount + 1];
        if (eventType.Split(tokens, SubjectToken.Separator) != TypeTokenCount)
        {
            throw new ArgumentException(
                $"CloudEvent type '{type}' must be '{TypePrefix}<domain>.<entity>.<event>.v<major>'.",
                nameof(type));
        }

        foreach (var token in tokens[..TypeTokenCount])
        {
            var violation = SubjectToken.GetViolation(eventType[token]);
            if (violation is not null)
            {
                throw new ArgumentException($"CloudEvent type '{type}' has a token that {violation}.", nameof(type));
            }
        }

        if (!IsMajorVersion(eventType[tokens[TypeTokenCount - 1]]))
        {
            throw new ArgumentException(
                $"CloudEvent type '{type}' must end with '.v<major>', where <major> is an ASCII number without leading zeros.",
                nameof(type));
        }

        return eventType;
    }
}
