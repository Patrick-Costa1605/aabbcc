using System.Collections.Concurrent;
using System.Diagnostics;

namespace Lab.Messaging.Web;

/// <summary>
/// Página "Modos de leitura": usa o cliente de cada plataforma diretamente, sem a interface comum,
/// para mostrar o que as distingue. Aqui fica só o que é igual: chaves, contagens e ordem.
/// </summary>
public abstract class NativeLab : IAsyncDisposable
{
    protected const string Topic = "lab.nativo";
    protected const int MaxConsumers = 6;
    private static readonly string[] Keys = Enumerable.Range(1, 24).Select(i => $"M-{i:00}").ToArray();

    /// <summary>Para o ecrã animar: ("send"|"deliver"|"repeat"|"fail", consumidor, chave).</summary>
    public Action<string, string, string>? Observer { get; set; }

    private readonly long[] _lanes = new long[3];

    /// <summary>Mensagens enviadas para cada partição (só Kafka).</summary>
    public long[] LaneCounts
    {
        get { lock (_gate) return [.. _lanes]; }
    }

    protected void CountLane(int lane)
    {
        lock (_gate) _lanes[lane]++;
    }

    private readonly object _gate = new();
    private readonly Dictionary<string, int> _sentSeq = new();
    private readonly Dictionary<string, int> _highest = new();
    private readonly HashSet<string> _done = [];
    private readonly ConcurrentQueue<string> _log = new();
    private long _next, _sent, _received, _repeated, _outOfOrder, _rejected, _delayed;
    private int _rejectPending;
    private int _consumerCounter;

    protected readonly List<NativeConsumer> Consumers = [];
    protected string Env { get; private set; } = "";
    protected string Mode { get; private set; } = "";
    protected string Run { get; private set; } = "";
    protected bool Running { get; private set; }

    public abstract NativeInfo Info { get; }

    protected abstract Task OpenAsync();
    protected abstract Task<NativeConsumer> CreateConsumerAsync(string name);
    protected abstract Task PublishAsync(string body, string key, int? delaySeconds);
    protected abstract Task CloseAsync();
    public abstract Task RewindAsync(int seconds);

    public async Task StartAsync(string env, string mode)
    {
        await StopAsync();
        if (!Info.Modes.Any(m => m.Id == mode)) throw new InvalidOperationException($"Modo desconhecido: {mode}");
        Env = env;
        Mode = mode;
        Run = Guid.NewGuid().ToString("N")[..8];
        lock (_gate)
        {
            _sentSeq.Clear(); _highest.Clear(); _done.Clear(); _log.Clear();
            _next = _sent = _received = _repeated = _outOfOrder = _rejected = _delayed = 0;
            _rejectPending = 0;
            _consumerCounter = 0;
            Array.Clear(_lanes);
        }

        await OpenAsync();
        Running = true;
        await AddAsync();
        await AddAsync();
        Log($"a correr em modo {Info.Modes.First(m => m.Id == mode).Label}");
    }

    public async Task StopAsync()
    {
        if (!Running) return;
        Running = false;
        foreach (var consumer in Snapshot(Consumers)) await consumer.DisposeAsync();
        lock (Consumers) Consumers.Clear();
        await CloseAsync();
    }

    public async Task AddAsync()
    {
        Ensure();
        if (Snapshot(Consumers).Length >= MaxConsumers) throw new InvalidOperationException($"Máximo de {MaxConsumers} consumidores.");
        var consumer = await CreateConsumerAsync($"C{++_consumerCounter}");
        lock (Consumers) Consumers.Add(consumer);
        Log($"{consumer.Name} entrou");
    }

    public async Task RemoveAsync()
    {
        Ensure();
        NativeConsumer? consumer;
        lock (Consumers)
        {
            consumer = Consumers.FirstOrDefault(); // sai o mais antigo: é o que costuma estar a trabalhar
            if (consumer is not null) Consumers.RemoveAt(0);
        }

        if (consumer is null) return;
        await consumer.DisposeAsync();
        Log($"{consumer.Name} saiu");
    }

    public async Task SendAsync(int count)
    {
        Ensure();
        count = Math.Clamp(count, 1, 500);
        for (var i = 0; i < count; i++) await SendOneAsync(null);
    }

    public async Task SendDelayedAsync(int seconds)
    {
        Ensure();
        if (!Info.Modes.First(m => m.Id == Mode).AllowsDelay)
            throw new InvalidOperationException("Este modo (ou esta plataforma) não faz entrega adiada.");
        seconds = Math.Clamp(seconds, 1, 60);
        await SendOneAsync(seconds);
        Interlocked.Increment(ref _delayed);
        Log($"mensagem enviada com entrega adiada de {seconds} s");
    }

    private async Task SendOneAsync(int? delaySeconds)
    {
        string key;
        int seq;
        lock (_gate)
        {
            key = Keys[(int)(_next++ % Keys.Length)];
            seq = delaySeconds is null ? _sentSeq[key] = _sentSeq.GetValueOrDefault(key) + 1 : 0;
        }

        // seq 0 = mensagem adiada, fica fora das contas de ordem.
        var id = Guid.NewGuid().ToString("N")[..8];
        await PublishAsync($"{Run}|{key}|{seq}|{id}|{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}", key, delaySeconds);
        Interlocked.Increment(ref _sent);
        Observer?.Invoke("send", "", key);
    }

    public Task RejectNext()
    {
        Ensure();
        Interlocked.Increment(ref _rejectPending);
        Log("a próxima mensagem recebida vai ser rejeitada uma vez");
        return Task.CompletedTask;
    }

    /// <summary>
    /// Processa uma mensagem (demora um pouco, como trabalho real). Devolve false se deve ser rejeitada.
    /// </summary>
    public async Task<bool> HandleAsync(NativeConsumer consumer, string body, CancellationToken ct)
    {
        var parts = body.Split('|');
        if (parts.Length < 5 || parts[0] != Run) return true; // sobras de outra execução
        var (key, seq, id) = (parts[1], int.Parse(parts[2]), parts[3]);
        if (Interlocked.CompareExchange(ref _rejectPending, 0, 0) > 0 && Interlocked.Decrement(ref _rejectPending) >= 0)
        {
            Interlocked.Increment(ref _rejected);
            Log($"{consumer.Name} rejeitou {key} #{seq}");
            Observer?.Invoke("fail", consumer.Name, key);
            return false;
        }

        await Task.Delay(Random.Shared.Next(5, 40), ct);
        lock (_gate)
        {
            _received++;
            consumer.Count++;
            consumer.Keys.Add(key);
            var note = "";
            if (!_done.Add(id))
            {
                _repeated++;
                note = " · repetida";
            }
            else if (seq > 0)
            {
                if (seq < _highest.GetValueOrDefault(key))
                {
                    _outOfOrder++;
                    note = " · fora de ordem";
                }

                _highest[key] = Math.Max(seq, _highest.GetValueOrDefault(key));
            }
            else
            {
                var waited = (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - long.Parse(parts[4])) / 1000.0;
                note = $" · adiada, chegou ao fim de {waited:0.0} s";
                Log($"{consumer.Name} recebeu a mensagem adiada ao fim de {waited:0.0} s");
            }

            Observer?.Invoke(note.Contains("repetida") ? "repeat" : "deliver", consumer.Name, key);
            consumer.Last.Enqueue($"{key} #{seq}{note}");
            while (consumer.Last.Count > 6) consumer.Last.TryDequeue(out _);
        }

        return true;
    }

    public void Log(string text)
    {
        _log.Enqueue($"{DateTime.Now:HH:mm:ss}  {text}");
        while (_log.Count > 30) _log.TryDequeue(out _);
    }

    public NativeState Snapshot(string currentEnv)
    {
        var consumers = Snapshot(Consumers);
        lock (_gate)
        {
            return new NativeState(Info, currentEnv, Running, Running ? Mode : "",
                _sent, _received, _done.Count, _repeated, _outOfOrder, _rejected,
                consumers.Select(c => new NativeConsumerDto(c.Name, c.Status, c.Assignment, c.Count,
                    c.Keys.Order().ToArray(), c.Last.Reverse().ToArray())).ToArray(),
                _log.Reverse().ToArray());
        }
    }

    private static NativeConsumer[] Snapshot(List<NativeConsumer> list)
    {
        lock (list) return [.. list];
    }

    private void Ensure()
    {
        if (!Running) throw new InvalidOperationException("Escolha um modo e carregue em Começar.");
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        GC.SuppressFinalize(this);
    }
}

public abstract class NativeConsumer(string name) : IAsyncDisposable
{
    public string Name { get; } = name;
    public long Count;
    public volatile string Status = "a ligar";
    public volatile string Assignment = "";
    public HashSet<string> Keys { get; } = [];
    public ConcurrentQueue<string> Last { get; } = new();
    public abstract ValueTask DisposeAsync();
}

public sealed record NativeMode(string Id, string Label, string Explain, bool AllowsDelay = false);
public sealed record NativeInfo(string Platform, NativeMode[] Modes, string Reject, string Rewind, string Missing);
public sealed record NativeConsumerDto(string Name, string Status, string Assignment, long Count, string[] Keys, string[] Last);
public sealed record NativeState(NativeInfo Info, string Env, bool Running, string Mode, long Sent, long Received,
    long Distinct, long Repeated, long OutOfOrder, long Rejected, NativeConsumerDto[] Consumers, string[] Log);
