// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Runtime;

/// <summary>
/// Checks that an event belongs to the organization of the stream it is published to.
/// </summary>
/// <remarks>
/// The organization is the part of the stream key <c>{organization}/{aggregate-id}</c> before the first <c>/</c>
/// (see <see cref="NatsStreamKey"/>), compared ordinally. A key without an organization never matches.
/// </remarks>
internal static class OrganizationGuard
{
    /// <summary>
    /// Throws if <paramref name="organization"/> isn't the organization in the key of <paramref name="streamId"/>.
    /// </summary>
    /// <param name="streamId">The stream the event is published to.</param>
    /// <param name="organization">The <c>organization</c> extension of the event.</param>
    /// <exception cref="ArgumentNullException"><paramref name="organization"/> is <see langword="null"/>.</exception>
    /// <exception cref="OrganizationMismatchException">The key of <paramref name="streamId"/> isn't
    /// <c>{organization}/{aggregate-id}</c>, or its organization isn't <paramref name="organization"/>.</exception>
    public static void ThrowIfMismatch(StreamId streamId, string organization)
    {
        ArgumentNullException.ThrowIfNull(organization);

        var key = streamId.GetKeyAsString();
        if (!NatsStreamKey.TryParse(key, out var streamOrganization, out _)
            || !key.AsSpan(streamOrganization).SequenceEqual(organization))
        {
            // The organizations identify a tenant, so the message leaves them out.
            throw new OrganizationMismatchException(
                $"The CloudEvent's organization doesn't match the organization of the stream key, in stream namespace '{streamId.GetNamespace()}'.");
        }
    }
}
