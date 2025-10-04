using System;
using System.ComponentModel;
using System.Diagnostics;

namespace SocketAsync
{
    /// <summary>
    /// Event arguments raised when a client connects (server side).
    /// </summary>
    [Serializable]
    [DebuggerDisplay("Connected: {ClientId,nq} at {Timestamp:u}")]
    public sealed class ClientConnectedEventArgs : EventArgs
    {
        /// <summary>Gets the identifier of the newly connected client.</summary>
        public string ClientId { get; }

        /// <summary>
        /// Backward-compatibility alias. Use <see cref="ClientId"/> instead.
        /// </summary>
        [Obsolete("Use ClientId instead. This property will be removed in a future version.", false)]
        [EditorBrowsable(EditorBrowsableState.Never)]
        [Browsable(false)]
        public string NewCient => ClientId;

        /// <summary>Gets the UTC timestamp when the event was created.</summary>
        public DateTimeOffset Timestamp { get; }

        /// <summary>Initializes a new instance of the <see cref="ClientConnectedEventArgs"/> class.</summary>
        /// <param name="newCient">The identifier of the newly connected client.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="newCient"/> is null.</exception>
        public ClientConnectedEventArgs(string newCient)
        {
            if (newCient == null) throw new ArgumentNullException(nameof(newCient));
            ClientId = newCient;
            Timestamp = DateTimeOffset.UtcNow;
        }
    }

    /// <summary>
    /// Event arguments raised when text is received from a client.
    /// </summary>
    [Serializable]
    [DebuggerDisplay("TextReceived: {ClientId,nq}, Length = {MessageLength}, at {Timestamp:u}")]
    public sealed class TextReceivedEventArgs : EventArgs
    {
        /// <summary>Gets the identifier of the client that sent the message.</summary>
        public string ClientId { get; }

        /// <summary>Gets the received message text.</summary>
        public string Message { get; }

        /// <summary>Gets the length of the received message.</summary>
        public int MessageLength => Message?.Length ?? 0;

        /// <summary>Gets the UTC timestamp when the event was created.</summary>
        public DateTimeOffset Timestamp { get; }

        /// <summary>Initializes a new instance of the <see cref="TextReceivedEventArgs"/> class.</summary>
        /// <param name="clientid">The identifier of the client that sent the message.</param>
        /// <param name="message">The message text.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="clientid"/> or <paramref name="message"/> is null.</exception>
        public TextReceivedEventArgs(string clientid, string message)
        {
            if (clientid == null) throw new ArgumentNullException(nameof(clientid));
            if (message == null) throw new ArgumentNullException(nameof(message));

            ClientId = clientid;
            Message = message;
            Timestamp = DateTimeOffset.UtcNow;
        }
    }

    /// <summary>
    /// Event arguments raised when a client disconnects.
    /// </summary>
    [Serializable]
    [DebuggerDisplay("Disconnected: {ClientId,nq} at {Timestamp:u}")]
    public class DisconnectedEventArgs : EventArgs // keep unsealed until shim is removed
    {
        /// <summary>Gets the identifier of the connection/client.</summary>
        public string ClientId { get; }

        /// <summary>
        /// Backward-compatibility alias. Use <see cref="ClientId"/> instead.
        /// </summary>
        [Obsolete("Use ClientId instead. This property will be removed in a future version.", false)]
        [EditorBrowsable(EditorBrowsableState.Never)]
        [Browsable(false)]
        public string ConnectionName => ClientId;

        /// <summary>Gets the UTC timestamp when the event was created.</summary>
        public DateTimeOffset Timestamp { get; }

        /// <summary>Initializes a new instance of the <see cref="DisconnectedEventArgs"/> class.</summary>
        /// <param name="clientId">The identifier of the connection/client.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="clientId"/> is null.</exception>
        public DisconnectedEventArgs(string clientId)
        {
            if (clientId == null) throw new ArgumentNullException(nameof(clientId));
            ClientId = clientId;
            Timestamp = DateTimeOffset.UtcNow;
        }
    }

    /// <summary>
    /// Event arguments raised when the client establishes a connection to a server (client side).
    /// </summary>
    [Serializable]
    [DebuggerDisplay("Connected: {ClientId,nq} at {Timestamp:u}")]
    public sealed class ConnectedEventArgs : EventArgs
    {
        /// <summary>Gets the identifier of the remote endpoint or logical server id.</summary>
        public string ClientId { get; }

        /// <summary>Gets the UTC timestamp when the event was created.</summary>
        public DateTimeOffset Timestamp { get; }

        /// <summary>Initializes a new instance of the <see cref="ConnectedEventArgs"/> class.</summary>
        /// <param name="clientId">The identifier of the remote endpoint or logical server id.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="clientId"/> is null.</exception>
        public ConnectedEventArgs(string clientId)
        {
            if (clientId == null) throw new ArgumentNullException(nameof(clientId));
            ClientId = clientId;
            Timestamp = DateTimeOffset.UtcNow;
        }
    }

    /// <summary>
    /// Backward compatibility shim. Use <see cref="DisconnectedEventArgs"/> instead.
    /// </summary>
    [Obsolete("Use DisconnectedEventArgs instead. This type will be removed in a future version.", false)]
    [EditorBrowsable(EditorBrowsableState.Never)]
    [Browsable(false)]
    public sealed class ConnectionDisconnectionEventArgs : DisconnectedEventArgs
    {
        /// <summary>Initializes a new instance of the <see cref="ConnectionDisconnectionEventArgs"/> class.</summary>
        /// <param name="clientId">The identifier of the connection/client.</param>
        public ConnectionDisconnectionEventArgs(string clientId) : base(clientId) { }
    }
}