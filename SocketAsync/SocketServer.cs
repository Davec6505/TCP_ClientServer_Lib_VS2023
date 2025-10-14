using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace SocketAsync
{
    /// <summary>
    /// Lightweight TCP text server based on <see cref="TcpListener"/> that manages multiple clients concurrently.
    /// <para>
    /// Messages are framed as UTF-8, line-delimited text (a trailing <c>\n</c> is appended on send and used for receive).
    /// </para>
    /// </summary>
    /// <remarks>
    /// - Event callbacks are invoked on background threads. Avoid long-running or blocking work inside handlers.<br/>
    /// - Call <see cref="StartListeningForIncommingConnection(System.Net.IPAddress,int)"/> to begin accepting clients and
    ///   <see cref="StopServer"/> to stop and disconnect everyone.<br/>
    /// - Do not call <see cref="StartListeningForIncommingConnection(System.Net.IPAddress,int)"/> more than once concurrently.
    /// </remarks>
    public class SocketServer
    {
        /// <summary>
        /// Raised when a client successfully connects to the server.
        /// </summary>
        /// <remarks>
        /// This delegate is invoked from a background thread associated with the accept/IO loop.
        /// </remarks>
        public EventHandler<ClientConnectedEventArgs> RaiseClientConnectedEvent;

        /// <summary>
        /// Raised when a line of text is received from a client.
        /// </summary>
        /// <remarks>
        /// - Messages are UTF-8 and line-delimited using <see cref="StreamReader.ReadLineAsync"/> semantics (CR, LF, or CRLF).<br/>
        /// - Invoked from a background thread.
        /// </remarks>
        public EventHandler<TextReceivedEventArgs> RaiseTextReceivedEvent;

        /// <summary>
        /// Raised when a client disconnects (either gracefully or due to error).
        /// </summary>
        /// <remarks>
        /// Invoked from a background thread.
        /// </remarks>
        public EventHandler<ConnectionDisconnectionEventArgs> RaiseClientDisconnectedEvent;

        IPAddress mIP;
        int mPort;
        //helper class to create servers
        private readonly ConcurrentDictionary<string, TcpClient> _clients;
        private TcpListener _Listener = null;
        // List<TcpClient> mClients;
        private CancellationTokenSource _cts;

        /// <summary>
        /// Initializes a new instance of the <see cref="SocketServer"/> class.
        /// </summary>
        public SocketServer()
        {
            //  mClients= new List<TcpClient>();
            _clients = new ConcurrentDictionary<string, TcpClient>();
        }

        /// <summary>
        /// Starts the TCP listener and begins accepting incoming client connections asynchronously.
        /// </summary>
        /// <param name="ipaddr">
        /// The local IP address to bind to. Defaults to <see cref="IPAddress.Any"/> when <c>null</c>.
        /// </param>
        /// <param name="port">
        /// The TCP port to listen on. Defaults to <c>23000</c> when less than zero.
        /// </param>
        /// <returns>
        /// A task that represents the lifetime of the accept loop. The task completes when the listener is stopped via <see cref="StopServer"/>
        /// or when an unrecoverable shutdown occurs.
        /// </returns>
        /// <remarks>
        /// - This method runs an indefinite accept loop. Typical usage is to fire-and-forget the returned task:<br/>
        ///   <code>
        ///   var server = new SocketAsync.SocketServer();
        ///   _ = server.StartListeningForIncommingConnection(); // keep running in background
        ///   </code>
        /// - Multiple concurrent calls are not supported.<br/>
        /// - Note: the method name contains a spelling typo kept for backward compatibility.
        /// </remarks>
        public async Task StartListeningForIncommingConnection(IPAddress ipaddr = null, int port = 23000)
        {
            _cts = new CancellationTokenSource();

            if (ipaddr == null) { ipaddr = IPAddress.Any; }
            if (port < 0) { port = 23000; }

            mIP = ipaddr;
            mPort = port;

            _Listener = new TcpListener(mIP, mPort);
            _Listener.Start();

            while (!_cts.Token.IsCancellationRequested)
            {
                try
                {
                    var client = await _Listener.AcceptTcpClientAsync().ConfigureAwait(false);

                    var clientId = client.Client.RemoteEndPoint?.ToString() ?? Guid.NewGuid().ToString();
                    _clients[clientId] = client;

                    RaiseClientConnectedEvent?.Invoke(this, new ClientConnectedEventArgs(clientId));

                    var handler = new ClientHandler(client, clientId, RemoveClient);
                    handler.TextReceived += OnRaiseTextReceivedEvent;
                    handler.ClientDisconnected += OnRaiseClientDisconnectedEvent;

                    _ = handler.ProcessAsync(_cts.Token);
                }
                catch (ObjectDisposedException)
                {
                    // Listener stopped during shutdown
                    break;
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"Accept failed: {ex.Message}");
                }
            }
        }

        /// <summary>
        /// Removes a client from tracking and raises a disconnect event.
        /// </summary>
        /// <param name="clientid">The identifier of the client to remove.</param>
        private void RemoveClient(string clientid)
        {
            if (_clients.TryRemove(clientid, out var client))
            {
                client.Close();

                RaiseClientDisconnectedEvent?.Invoke(this,
                        new ConnectionDisconnectionEventArgs(clientid));

            }
        }

        /// <summary>
        /// Sends a UTF-8, line-delimited message to a single connected client.
        /// </summary>
        /// <param name="clientId">The target client identifier, as returned by <see cref="GetConnectedClientIds"/> and event args.</param>
        /// <param name="message">The message text. If <c>null</c>, an empty string is sent.</param>
        /// <returns><c>true</c> if the message was enqueued to the client's stream; otherwise, <c>false</c>.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="clientId"/> is <c>null</c>.</exception>
        /// <remarks>
        /// Appends a trailing <c>\n</c> to delimit the message. The write is performed asynchronously on the client's network stream.
        /// </remarks>
        public async Task<bool> SendToClientAsync(string clientId, string message)
        {
            if (clientId == null) throw new ArgumentNullException(nameof(clientId));
            if (message == null) message = string.Empty;

            if (_clients.TryGetValue(clientId, out var client))
            {
                try
                {
                    var buffer = Encoding.UTF8.GetBytes(message + "\n");
                    var stream = client.GetStream();
                    await stream.WriteAsync(buffer, 0, buffer.Length).ConfigureAwait(false);
                    return true;
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"SendToClientAsync failed for {clientId}: {ex.Message}");
                }
            }
            return false;
        }

        /// <summary>
        /// Returns a snapshot of the currently connected client identifiers.
        /// </summary>
        /// <returns>An immutable snapshot of client ids that can be used to target messages.</returns>
        public IReadOnlyCollection<string> GetConnectedClientIds()
        {
            return _clients.Keys.ToArray();
        }

        /// <summary>
        /// Broadcasts a UTF-8, line-delimited message to all currently connected clients.
        /// </summary>
        /// <param name="message">The message text. If <c>null</c>, an empty string is sent to all clients.</param>
        /// <returns>A task representing the asynchronous broadcast operation.</returns>
        /// <remarks>
        /// - Appends a trailing <c>\n</c> to delimit the message.<br/>
        /// - Sends are performed sequentially to each client; a failure to one client is logged and does not prevent sending to others.
        /// </remarks>
        public async Task SendToAllAsync(string message)
        {
            var buffer = Encoding.UTF8.GetBytes(message + "\n");
            foreach (var kvp in _clients)
            {
                try
                {
                    var stream = kvp.Value.GetStream();
                    await stream.WriteAsync(buffer, 0, buffer.Length);
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"Failed to send message to {kvp.Key}: {ex.Message}");
                }
            }
        }

        /// <summary>
        /// Stops accepting new connections and disconnects all connected clients.
        /// </summary>
        /// <remarks>
        /// This method cancels the accept loop, stops the underlying listener, closes all client sockets, and clears the client set.
        /// It is safe to call multiple times.
        /// </remarks>
        public void StopServer()
        {
            try
            {
                if (_Listener != null)
                {
                    _cts?.Cancel();
                    _Listener.Stop();
                }
                foreach (var c in _clients.Values)
                {
                    try { c.Close(); } catch { /* ignore */ }
                }
                _clients.Clear();
            }
            catch (Exception ex)
            {
                Debug.WriteLine(ex.Message);

            }
        }

        /// <summary>
        /// Invokes <see cref="RaiseClientConnectedEvent"/> with the provided arguments.
        /// </summary>
        /// <param name="sender">The event sender.</param>
        /// <param name="e">Event data describing the connected client.</param>
        /// <remarks>
        /// Advanced: override to customize event dispatch. Called on a background thread.
        /// </remarks>
        protected virtual void OnRaiseClientConnectedEvent(object sender, ClientConnectedEventArgs e)
        {
            //create a temporary copy of the eventhandler to avoid any raise conditions
            EventHandler<ClientConnectedEventArgs> handler = RaiseClientConnectedEvent;

            if (handler != null)
            {
                handler(this, e);
            }
        }

        /// <summary>
        /// Invokes <see cref="RaiseTextReceivedEvent"/> with the provided arguments.
        /// </summary>
        /// <param name="sender">The event sender.</param>
        /// <param name="e">Event data containing the received text.</param>
        /// <remarks>
        /// Advanced: override to customize event dispatch. Called on a background thread.
        /// </remarks>
        protected virtual void OnRaiseTextReceivedEvent(object sender, TextReceivedEventArgs e)
        {
            EventHandler<TextReceivedEventArgs> handler = RaiseTextReceivedEvent;

            if (handler != null)
            {
                handler(this, e);
            }
        }

        /// <summary>
        /// Invokes <see cref="RaiseClientDisconnectedEvent"/> with the provided arguments.
        /// </summary>
        /// <param name="sender">The event sender.</param>
        /// <param name="e">Event data describing the disconnected client.</param>
        /// <remarks>
        /// Advanced: override to customize event dispatch. Called on a background thread.
        /// </remarks>
        protected virtual void OnRaiseClientDisconnectedEvent(object sender, ConnectionDisconnectionEventArgs e)
        {
            EventHandler<ConnectionDisconnectionEventArgs> handler = RaiseClientDisconnectedEvent;
            if (handler != null)
            {
                handler(this, e);
            }
        }

    }

    /// <summary>
    /// Handles IO for a single client connection and surfaces events back to <see cref="SocketServer"/>.
    /// </summary>
    /// <remarks>
    /// Reads UTF-8 line-delimited text with <see cref="StreamReader.ReadLineAsync"/>. When the stream ends or an error occurs,
    /// the client is removed and a disconnect event is raised.
    /// </remarks>
    public class ClientHandler
    {
        private readonly TcpClient _client;
        private readonly string _clientId;
        private readonly Action<string> _removeClient;

        /// <summary>
        /// Raised when a complete line of text is read from the client.
        /// </summary>
        public event EventHandler<TextReceivedEventArgs> TextReceived;

        /// <summary>
        /// Raised after the client disconnects and has been removed from the server's registry.
        /// </summary>
        public event EventHandler<ConnectionDisconnectionEventArgs> ClientDisconnected;

        /// <summary>
        /// Initializes a new instance of the <see cref="ClientHandler"/> class.
        /// </summary>
        /// <param name="client">The connected <see cref="TcpClient"/> instance.</param>
        /// <param name="clientId">The identifier assigned to the client (usually the remote endpoint string).</param>
        /// <param name="removeClient">A callback used to remove the client from the server registry.</param>
        public ClientHandler(TcpClient client, string clientId,  Action<string> removeClient)
        {
            _client = client;
            _clientId = clientId;
            _removeClient = removeClient;
        }

        /// <summary>
        /// Processes the client's incoming data until cancellation is requested or the connection closes.
        /// </summary>
        /// <param name="cancellationToken">A token used to request shutdown.</param>
        /// <returns>A task representing the asynchronous read loop.</returns>
        /// <remarks>
        /// Each line read results in a <see cref="TextReceived"/> event invocation. Upon completion, the client is removed and
        /// <see cref="ClientDisconnected"/> is raised.
        /// </remarks>
        public async Task ProcessAsync(CancellationToken cancellationToken)
        {
            try
            {
                var stream = _client.GetStream();
                var reader = new StreamReader(stream, Encoding.UTF8);

                while (!cancellationToken.IsCancellationRequested)
                {
                    var line = await reader.ReadLineAsync();
                    if (line == null)
                    {
                        break;
                    }

                    TextReceived?.Invoke(this, new TextReceivedEventArgs(_clientId, line));
                }
            }
            catch (Exception ex)
            {
                throw new Exception(ex.Message, ex);
            }
            finally
            {
                _removeClient(_clientId);
                ClientDisconnected?.Invoke(this, new ConnectionDisconnectionEventArgs(_clientId));
            }
        }
    }
}