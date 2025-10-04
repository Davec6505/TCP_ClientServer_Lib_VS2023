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
    public class SocketServer
    {


        public EventHandler<ClientConnectedEventArgs> RaiseClientConnectedEvent;
        public EventHandler<TextReceivedEventArgs>RaiseTextReceivedEvent;
        public EventHandler<ConnectionDisconnectionEventArgs> RaiseClientDisconnectedEvent;

        IPAddress mIP;
        int mPort;
        //helper class to create servers
        private readonly ConcurrentDictionary<string, TcpClient> _clients;
        private TcpListener _Listener = null;
       // List<TcpClient> mClients;
        private CancellationTokenSource _cts;


        public SocketServer()
        {
          //  mClients= new List<TcpClient>();
            _clients = new ConcurrentDictionary<string, TcpClient>();
        }


        public async Task StartListeningForIncommingConnection(IPAddress ipaddr = null,int port = 23000)
        {
            _cts = new CancellationTokenSource();

            if(ipaddr == null) { ipaddr = IPAddress.Any; }  
            if(port < 0) { port = 23000; }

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


        private void RemoveClient(string clientid)
        {
            if (_clients.TryRemove(clientid,out var client))
            {            
                client.Close();

                RaiseClientDisconnectedEvent?.Invoke(this,
                        new ConnectionDisconnectionEventArgs(clientid));

            }
        }

        // Send to exactly one client by id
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

        // List connected client ids (useful for picking a target)
        public IReadOnlyCollection<string> GetConnectedClientIds()
        {
            return _clients.Keys.ToArray();
        }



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



        //Inorder to Stop the server properly 2 procedures must be followed
        //a) Stop the Listener from accepting any new clients.
        //b) Disconnect all conected clients 
        //c) finally shut down the server
        public void StopServer()
        {
            try
            {
                if (_Listener != null)
                {
                    _cts?.Cancel();
                    _Listener.Stop();
                }
                foreach(var c in _clients.Values)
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

        protected virtual void OnRaiseClientConnectedEvent(object sender, ClientConnectedEventArgs e)
        {
            //create a temporary copy of the eventhandler to avoid any raise conditions
            EventHandler<ClientConnectedEventArgs> handler = RaiseClientConnectedEvent;

            if (handler != null)
            {
                handler(this, e);
            }
        }

        protected virtual void OnRaiseTextReceivedEvent(object sender, TextReceivedEventArgs e)
        {
            EventHandler<TextReceivedEventArgs> handler = RaiseTextReceivedEvent;

            if (handler != null)
            {
                handler(this, e);
            }
        }

        protected virtual void OnRaiseClientDisconnectedEvent(object sender, ConnectionDisconnectionEventArgs e)
        {
            EventHandler<ConnectionDisconnectionEventArgs> handler = RaiseClientDisconnectedEvent;
            if (handler != null)
            {
                handler(this, e);
            }
        }

    }



    public class ClientHandler
    {
        private readonly TcpClient _client;
        private readonly string _clientId;
        private readonly Action<string> _removeClient;

        public event EventHandler<TextReceivedEventArgs> TextReceived;
        public event EventHandler<ConnectionDisconnectionEventArgs> ClientDisconnected;

        public ClientHandler(TcpClient client, string clientId,  Action<string> removeClient)
        {
            _client = client;
            _clientId = clientId;
            _removeClient = removeClient;
        }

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
