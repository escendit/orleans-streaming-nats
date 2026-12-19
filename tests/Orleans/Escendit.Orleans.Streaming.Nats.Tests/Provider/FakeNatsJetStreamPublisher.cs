// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;
using NATS.Client.Core;

/// <summary>
/// An in-memory <see cref="INatsJetStreamPublisher"/>: records every publish and answers with a configurable
/// acknowledgement or exception.
/// </summary>
internal sealed class FakeNatsJetStreamPublisher : INatsJetStreamPublisher
{
    private readonly List<PublishedMessage> _published = [];

    /// <summary>
    /// Gets the published messages, in order.
    /// </summary>
    /// <value>The messages.</value>
    public IReadOnlyList<PublishedMessage> Published => _published;

    /// <summary>
    /// Gets or sets the acknowledgement for a publish, by its zero-based index. Defaults to a stored message in the
    /// <c>EVENTS</c> stream, with the index + 1 as the sequence.
    /// </summary>
    /// <value>The acknowledgement factory.</value>
    public Func<int, NatsPublishAck> Ack { get; set; } = index => new("EVENTS", (ulong)index + 1, Duplicate: false);

    /// <summary>
    /// Gets or sets the exception every publish throws after recording the message, or <see langword="null"/>.
    /// </summary>
    /// <value>The exception.</value>
    public Exception? Exception { get; set; }

    /// <summary>
    /// Gets or sets a log that records every publish as <c>publish</c>, so a test can check its order against other
    /// calls, or <see langword="null"/>.
    /// </summary>
    /// <value>The call log.</value>
    public IList<string>? CallLog { get; set; }

    /// <summary>
    /// Gets or sets an action every publish runs after recording the message and before it answers, so a test can
    /// act while a publish is in flight, such as cancel the caller's token, or <see langword="null"/>.
    /// </summary>
    /// <value>The action.</value>
    public Action? Publishing { get; set; }

    /// <inheritdoc />
    public ValueTask<NatsPublishAck> PublishAsync(
        string subject,
        ReadOnlyMemory<byte> data,
        NatsHeaders headers,
        CancellationToken cancellationToken)
    {
        var index = _published.Count;
        _published.Add(new(subject, data.ToArray(), headers, cancellationToken));
        CallLog?.Add("publish");
        Publishing?.Invoke();

        return Exception is null
            ? ValueTask.FromResult(Ack(index))
            : ValueTask.FromException<NatsPublishAck>(Exception);
    }

    /// <summary>
    /// A recorded publish.
    /// </summary>
    /// <param name="Subject">The subject.</param>
    /// <param name="Data">A copy of the body.</param>
    /// <param name="Headers">The headers.</param>
    /// <param name="CancellationToken">The token passed to the publish.</param>
    internal sealed record PublishedMessage(
        string Subject,
        byte[] Data,
        NatsHeaders Headers,
        CancellationToken CancellationToken);
}
