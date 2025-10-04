#define TEST

using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace SocketAsync
{
    /// <summary>
    /// Lightweight TCP client for connecting to a single server, sending text messages, and raising
    /// events for received data, connection, and disconnection.
    /// </summary>
    /// <remarks>
    /// - Encoding: UTF-8 by default (configurable via constructor).<br/>
    /// - Framing: messages sent via <see cref="SendToServerAsync(string, CancellationToken)"/> are line-delimited (terminator is <c>\r\n</c>).<br/>
    /// - Threading: events are raised on a ThreadPool thread from a background read loop.<br/>
    /// - Thread-safety: <see cref="IsConnected"/> is thread-safe. Do not call connect/close concurrently.
    ///   Concurrent writes to the same instance are not synchronized by this class.
    /// </remarks>
    public class SocketClient : IDisposable
    {
        /// <summary>
        /// Raised when a line of text is received from the server.
        /// </summary>
        /// <remarks>
        /// This event is raised by a background read loop on a ThreadPool thread.
        /// Handlers should be resilient to being called concurrently and should marshal to the UI thread if required.
        /// </remarks>
        public event EventHandler<TextReceivedEventArgs> RaiseTextReceivedEvent;

        /// <summary>
        /// Raised when the client is disconnected from the server (either locally or remotely).
        /// </summary>
        /// <remarks>
        /// This event is raised once per disconnection. It is safe to subscribe/unsubscribe at any time.
        /// </remarks>
        public event EventHandler<DisconnectedEventArgs> RaiseServerDisconnectionEvent;

        /// <summary>
        /// Raised after a connection to the server has been established.
        /// </summary>
        /// <remarks>
        /// This event is raised when <see cref="ConnectToServerAsync(int, CancellationToken)"/> completes successfully.
        /// </remarks>
        public event EventHandler<ConnectedEventArgs> RaiseServerConnectedEvent;

        // Fields
        private IPAddress mServerIP;
        private int mServerPort;
        private TcpClient mClient;
        private NetworkStream mStream;
        private StreamReader mReader;
        private StreamWriter mWriter;
        private Encoding mEncoding = Encoding.UTF8;
        private CancellationTokenSource mCts;
        private readonly object mLock = new object();
        private bool mIsConnected;

        #region Constructors
        /// <summary>
        /// Initializes a new <see cref="SocketClient"/> with default UTF-8 encoding.
        /// </summary>
        public SocketClient()
        {
            mServerIP = null;
            mServerPort = 0;
            mClient = null;
        }

        /// <summary>
        /// Initializes a new <see cref="SocketClient"/> with a custom text <see cref="Encoding"/>.
        /// </summary>
        /// <param name="encoding">The text encoding to use for the stream reader/writer. Defaults to UTF-8 if null.</param>
        public SocketClient(Encoding encoding) : this()
        {
            if (encoding != null) mEncoding = encoding;
        }
        #endregion

        #region Properties
        /// <summary>
        /// Gets the configured server IP address.
        /// </summary>
        public IPAddress ServerIPAddress => mServerIP;

        /// <summary>
        /// Gets the configured server TCP port.
        /// </summary>
        public int ServerPort => mServerPort;

        /// <summary>
        /// Gets a value indicating whether the client is currently connected to the server.
        /// </summary>
        public bool IsConnected { get { lock (mLock) { return mIsConnected; } } }
        #endregion

        #region Setter method replacements
        /// <summary>
        /// Parses and sets the server IP address.
        /// </summary>
        /// <param name="_IPAddress">A string containing a valid IPv4 or IPv6 address.</param>
        /// <returns><c>true</c> if the address is valid and set; otherwise, <c>false</c>.</returns>
        public bool SetServerIPAddress(string _IPAddress)
        {
            IPAddress ipaddr = null;
            if (!IPAddress.TryParse(_IPAddress, out ipaddr))
            {
#if TEST
                Debug.WriteLine("Invalid IPAddress!");
#endif
                return false;
            }
            mServerIP = ipaddr;
            return true;
        }

        /// <summary>
        /// Parses and sets the server TCP port.
        /// </summary>
        /// <param name="_ServerPort">A string representation of the port number (1-65535).</param>
        /// <returns><c>true</c> if the port is valid and set; otherwise, <c>false</c>.</returns>
        public bool SetServerPort(string _ServerPort)
        {
            int port = -1;
            if (!int.TryParse(_ServerPort, out port) || port < 1 || port > 65535)
            {
#if TEST
                Debug.WriteLine("port number needs to be within <1 - 65535>");
#endif
                return false;
            }
            mServerPort = port;
            return true;
        }
        #endregion

        #region Socket events helpers
        /// <summary>
        /// Raises <see cref="RaiseTextReceivedEvent"/>.
        /// </summary>
        /// <param name="e">Event data describing the received message.</param>
        protected virtual void OnRaiseTextReceivedEvent(TextReceivedEventArgs e)
        {
            var handler = RaiseTextReceivedEvent;
            if (handler != null) handler(this, e);
        }

        /// <summary>
        /// Raises <see cref="RaiseServerDisconnectionEvent"/>.
        /// </summary>
        /// <param name="e">Event data describing the disconnection.</param>
        protected virtual void OnRaiseServerDisconnectedEvent(DisconnectedEventArgs e)
        {
            var handler = RaiseServerDisconnectionEvent;
            if (handler != null) handler(this, e);
        }

        /// <summary>
        /// Raises <see cref="RaiseServerConnectedEvent"/>.
        /// </summary>
        /// <param name="e">Event data describing the connection.</param>
        protected virtual void OnRaiseServerConnectedEvent(ConnectedEventArgs e)
        {
            var handler = RaiseServerConnectedEvent;
            if (handler != null) handler(this, e);
        }
        #endregion

        #region Server connection methods
        // Connect to server with timeout; returns once connected. Read loop runs in background.
        /// <summary>
        /// Asynchronously connects to the configured server with a timeout and starts a background read loop.
        /// </summary>
        /// <param name="connectTimeoutMs">Connection timeout in milliseconds. Defaults to 5000 ms.</param>
        /// <param name="cancellationToken">A token to cancel the connect operation.</param>
        /// <exception cref="InvalidOperationException">
        /// Thrown if already connected, or if the server IP/port has not been set or is invalid.
        /// </exception>
        /// <exception cref="TimeoutException">Thrown if the connection attempt times out.</exception>
        /// <remarks>
        /// On success, <see cref="RaiseServerConnectedEvent"/> is raised, and an internal background task begins
        /// reading from the network stream until disconnected.
        /// </remarks>
        public async Task ConnectToServerAsync(int connectTimeoutMs = 5000, CancellationToken cancellationToken = default(CancellationToken))
        {
            if (IsConnected) throw new InvalidOperationException("Already connected.");
            if (mServerIP == null) throw new InvalidOperationException("Server IP is not set.");
            if (mServerPort <= 0 || mServerPort > 65535) throw new InvalidOperationException("Server port is invalid.");

            mClient = new TcpClient();
            mClient.NoDelay = true; // disable Nagle for small, interactive writes
            mCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

            try
            {
                var connectTask = mClient.ConnectAsync(ServerIPAddress, ServerPort);
                var timeoutTask = Task.Delay(connectTimeoutMs, mCts.Token);
                var completed = await Task.WhenAny(connectTask, timeoutTask).ConfigureAwait(false);
                if (completed != connectTask)
                {
                    try { mClient.Close(); } catch { }
                    throw new TimeoutException("Connection timed out.");
                }

                mStream = mClient.GetStream();
                mReader = new StreamReader(mStream, mEncoding);
                mWriter = new StreamWriter(mStream, mEncoding) { AutoFlush = true };

                lock (mLock) { mIsConnected = true; }

#if TEST
                Debug.WriteLine($"Connected to server IP/Port: {ServerIPAddress} / {ServerPort}");
#endif
                OnRaiseServerConnectedEvent(new ConnectedEventArgs(mClient.Client.RemoteEndPoint.ToString()));

                // Start background read loop and return immediately
                _ = Task.Run(() => ReadDataAsync(mCts.Token));
            }
            catch
            {
                // Clean up on failure
                CloseAndDisconnect();
                throw;
            }
        }

        /// <summary>
        /// Safely closes the connection and releases network resources. If a connection was active,
        /// a single <see cref="RaiseServerDisconnectionEvent"/> is raised.
        /// </summary>
        public void CloseAndDisconnect()
        {
            bool wasConnected;
            string remoteId = "server";
            try { remoteId = mClient?.Client?.RemoteEndPoint?.ToString() ?? remoteId; } catch { }

            lock (mLock)
            {
                wasConnected = mIsConnected;
                mIsConnected = false;
            }

            try { mCts?.Cancel(); } catch { }
            try { mReader?.Dispose(); } catch { }
            try { mWriter?.Dispose(); } catch { }
            try { mStream?.Dispose(); } catch { }
            try { mClient?.Close(); } catch { }

            mReader = null;
            mWriter = null;
            mStream = null;
            mClient = null;
            mCts = null;

            // If we were connected and this is an explicit close, raise a disconnect event
            if (wasConnected)
            {
                OnRaiseServerDisconnectedEvent(new DisconnectedEventArgs(remoteId));
            }
        }
        #endregion

        #region Data reception and transfer methods
        /// <summary>
        /// Background read loop that reads from the network stream and raises text received events.
        /// </summary>
        /// <param name="cancellationToken">Token to cancel the read loop.</param>
        private async Task ReadDataAsync(CancellationToken cancellationToken)
        {
            char[] buff = new char[1024];

            try
            {
                while (IsConnected && !cancellationToken.IsCancellationRequested)
                {
                    int byte_count = await mReader.ReadAsync(buff, 0, buff.Length).ConfigureAwait(false);

                    // StreamReader.ReadAsync returns 0 on end-of-stream
                    if (byte_count <= 0)
                    {
#if TEST
                        Debug.WriteLine($"byte received: {byte_count} <Disconnected from server>");
#endif
                        CloseAndDisconnect();
                        break;
                    }

                    var message = new string(buff, 0, byte_count);
#if TEST
                    Debug.WriteLine($"byte received: {byte_count} <{message}>");
#endif
                    var clientId = "server";
                    try { clientId = mClient?.Client?.RemoteEndPoint?.ToString() ?? clientId; } catch { }
                    OnRaiseTextReceivedEvent(new TextReceivedEventArgs(clientId, message));
                }
            }
            catch (Exception ex)
            {
#if TEST
                Debug.WriteLine(ex.Message);
#endif
                CloseAndDisconnect();
            }
        }

        /// <summary>
        /// Asynchronously sends a line of text to the server.
        /// </summary>
        /// <param name="user_input">The text to send. A newline terminator is appended for line framing.</param>
        /// <param name="cancellationToken">A token to cancel the send operation.</param>
        /// <exception cref="InvalidOperationException">Thrown if the client is not connected.</exception>
        /// <remarks>
        /// Uses <see cref="StreamWriter.WriteLineAsync(string)"/> with <see cref="StreamWriter.AutoFlush"/> enabled.
        /// Ensure your server expects line-delimited messages; otherwise, adjust framing.
        /// </remarks>
        public async Task SendToServerAsync(string user_input, CancellationToken cancellationToken = default(CancellationToken))
        {
            if (string.IsNullOrEmpty(user_input))
            {
#if TEST
                Debug.WriteLine("no data supplied to send to server....");
#endif
                return;
            }

            if (!IsConnected || mWriter == null)
            {
#if TEST
                Debug.WriteLine("Not connected...");
#endif
                throw new InvalidOperationException("Not connected.");
            }

            cancellationToken.ThrowIfCancellationRequested();

            await mWriter.WriteLineAsync(user_input).ConfigureAwait(false);
#if TEST
            Debug.WriteLine("Data sent...");
#endif
        }
        #endregion

        /// <summary>
        /// Releases all resources used by the <see cref="SocketClient"/>.
        /// </summary>
        /// <remarks>
        /// Equivalent to calling <see cref="CloseAndDisconnect"/>. Safe to call multiple times.
        /// </remarks>
        public void Dispose()
        {
            CloseAndDisconnect();
        }
    }
}
