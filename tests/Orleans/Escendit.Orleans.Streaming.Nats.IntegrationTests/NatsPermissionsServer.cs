// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

using System.Reflection;
using DotNet.Testcontainers.Builders;
using NATS.Client.Core;
using Testcontainers.Nats;

/// <summary>
/// A NATS server of its own, whose users have the permissions that the README suggests
/// (<c>Hosting/nats-permissions.conf</c>). Every test that uses it starts its own server, so it can use the provider's
/// default names.
/// </summary>
internal sealed class NatsPermissionsServer : IAsyncDisposable
{
    /// <summary>
    /// The user that sets up and inspects the streams. It has every permission.
    /// </summary>
    public const string Admin = "admin";

    /// <summary>
    /// The user of a silo whose streams are managed outside the application.
    /// </summary>
    public const string Silo = "silo";

    /// <summary>
    /// The user of a silo that creates and updates its streams.
    /// </summary>
    public const string ProvisioningSilo = "provisioning-silo";

    /// <summary>
    /// The user of a cluster client, which only publishes.
    /// </summary>
    public const string Client = "client";

    private const string ConfigResource = "nats-permissions.conf";
    private const string ConfigPath = "/etc/nats/permissions.conf";

    private readonly NatsContainer _container;

    private NatsPermissionsServer(NatsContainer container)
    {
        _container = container;
    }

    /// <summary>
    /// Starts a NATS server with the suggested permissions.
    /// </summary>
    /// <param name="cancellationToken">Cancels the start.</param>
    /// <returns>The started server.</returns>
    public static async Task<NatsPermissionsServer> StartAsync(CancellationToken cancellationToken)
    {
        var container = new NatsBuilder(NatsContainerFixture.Image)
            .WithResourceMapping(ReadConfig(), FilePath.Of(ConfigPath))
            .WithCommand("--config", ConfigPath)
            .Build();
        try
        {
            await container.StartAsync(cancellationToken);
        }
        catch
        {
            await container.DisposeAsync();
            throw;
        }

        return new(container);
    }

    /// <summary>
    /// Creates a connection as one of the users of the configuration. The password of each test user is
    /// <c>{user}-test-only</c>.
    /// </summary>
    /// <param name="user">The user, for example <see cref="Silo"/>.</param>
    /// <returns>The connection. It connects on first use.</returns>
    public NatsConnection Connect(string user) =>
        new(new NatsOpts
        {
            Url = _container.GetConnectionString(),
            AuthOpts = new NatsAuthOpts { Username = user, Password = $"{user}-test-only" },
        });

    /// <inheritdoc />
    public ValueTask DisposeAsync() => _container.DisposeAsync();

    private static byte[] ReadConfig()
    {
        using var stream = Assembly.GetExecutingAssembly().GetManifestResourceStream(ConfigResource)
            ?? throw new InvalidOperationException($"The embedded resource '{ConfigResource}' is missing.");
        using var buffer = new MemoryStream();
        stream.CopyTo(buffer);
        return buffer.ToArray();
    }
}
