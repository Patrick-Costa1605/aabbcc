using System.Collections.Concurrent;
using System.Diagnostics;

namespace Lab.Messaging.Web;

public sealed record LabStats(long Sent, long Delivered, long Repeated, long OutOfOrder, long Errors, long DeadLettered,
    long Pending, double? DelayTypical, double? DelayMax, double? Recovery);

public sealed record LabState(string Broker, string Env, IReadOnlyList<string> Environments, IReadOnlyList<LabMode> Modes,
    string Pattern, string Mode, int WorkMs, bool Flowing, Scene Scene, LabStats Stats);

/// <summary>O laboratório: cada ação do ecrã faz uma coisa real no broker ou num processo consumidor.</summary>
public sealed class LabSession : IAsyncDisposable
{
    private const string Topic = "lab.aula";
    private const string RequestTopic = "lab.aula.pedido";
    private static readonly string[] Machines = ["WB-07", "DA-01", "TST-02", "WB-08", "DA-02", "TST-03"];

    private readonly ILabBroker _broker;
    private readonly ILabPlatform _platform;
    private readonly Hub _hub;
    private readonly ConcurrentDictionary<string, long> _sentAt = new();
    private readonly ConcurrentDictionary<string, bool> _done = new();        // "grupo|corpo"
    private readonly ConcurrentDictionary<string, int> _highest = new();      // "grupo|máquina"
    private readonly ConcurrentQueue<double> _delays = new();
    // Quem tratou por último cada máquina, para medir quanto demora outro a assumir depois de uma falha.
    private readonly ConcurrentDictionary<string, string> _owner = new();      // "grupo|máquina" -> programa
    private volatile Failure? _failure;
    private double? _recovery;

    private sealed record Failure(string Name, HashSet<string> Keys, long Since);

    private long _delivered, _repeated, _outOfOrder, _errors, _dead, _deadMain;
    private int _sequence, _workMs = 100;
    private string _pattern = "pubsub", _mode;
    private ILabSender? _sender;
    private ILabBus? _requester;
    private CancellationTokenSource? _flow;
    private bool _prepared;

    public string Env { get; private set; }

    public LabSession(ILabBroker broker, ILabPlatform platform)
    {
        (_broker, _platform) = (broker, platform);
        _hub = new Hub(broker);
        _mode = platform.Modes[0].Id;
        Env = broker.Environments.Contains("Teste") ? "Teste" : broker.Environments[0];
    }

    public LabState State()
    {
        var delays = _delays.ToArray();
        Array.Sort(delays);
        var scene = _hub.Snapshot();
        var pending = _pattern == "pubsub" ? Math.Max(0, _sentAt.Count - _done.Keys.Count(k => k.StartsWith("A|")) - _deadMain) : 0;
        return new(_broker.Name, Env, _broker.Environments, _platform.Modes, _pattern, _mode, _workMs, _flow is not null, scene,
            new(scene.Sent, _delivered, _repeated, _outOfOrder, _errors, _dead, pending,
                delays.Length == 0 ? null : Math.Round(delays[delays.Length / 2], 1),
                delays.Length == 0 ? null : Math.Round(delays[^1], 1), _recovery));
    }

    public async Task DoAsync(string action, string? name, string? mode, int n)
    {
        var target = _hub.Members.FirstOrDefault(m => m.Name == name);
        switch (action)
        {
            case "env":
                if (!_broker.Environments.Contains(name ?? "")) throw new InvalidOperationException("Ambiente desconhecido.");
                await ResetAsync(_mode, _pattern);
                Env = name!;
                break;
            case "reset":
                if (mode is not null && _platform.Modes.All(m => m.Id != mode)) throw new InvalidOperationException("Modo desconhecido.");
                await ResetAsync(mode ?? _mode, name == "rpc" ? "rpc" : "pubsub");
                break;
            case "work":
                _workMs = Math.Clamp(n, 0, 3000);
                break;
            case "add":
                await AddAsync(second: name == "B");
                break;
            case "send":
                await SendManyAsync(Math.Clamp(n, 1, 60), error: false, delay: 0);
                break;
            case "burst":
                await SendManyAsync(Math.Clamp(n, 2, 30), error: false, delay: 0, machine: Machines[0]);
                break;
            case "error":
                await SendManyAsync(1, error: true, delay: 0);
                break;
            case "delayed":
                if (_platform.Modes.First(m => m.Id == _mode).AllowsDelay is false)
                    throw new InvalidOperationException("A entrega adiada só existe no Pulsar, em modo Shared.");
                await SendManyAsync(1, error: false, delay: Math.Clamp(n, 1, 60));
                break;
            case "flow":
                Flow(n > 0);
                break;
            case "ask":
                await AskAsync(invalid: n > 0);
                break;
            case "rewind":
                await RewindAsync();
                break;
            case "kill" when target is { Alive: true } or { Status: "congelado" }:
                Failed(target);
                _hub.Kill(target);
                break;
            case "freeze" when target is { Alive: true }:
                Failed(target);
                _hub.Freeze(target);
                break;
            case "leave" when target is { Alive: true }:
                await _hub.StopAsync(target);
                _hub.Say($"{target.Name} saiu de forma ordenada");
                break;
            default:
                throw new InvalidOperationException("Essa ação não é possível agora.");
        }
    }

    private async Task ResetAsync(string mode, string pattern)
    {
        Flow(false);
        await _hub.ResetAsync(Env, pattern == "rpc" ? "Equipamento" : "Máquinas");
        if (_sender is not null) await _sender.DisposeAsync();
        if (_requester is not null) await _requester.DisposeAsync();
        _sender = null;
        _requester = null;
        _prepared = false;
        (_mode, _pattern) = (mode, pattern);
        _sentAt.Clear(); _done.Clear(); _highest.Clear(); _delays.Clear();
        _delivered = _repeated = _outOfOrder = _errors = _dead = _deadMain = 0;
        _sequence = 0;
        _owner.Clear();
        _failure = null;
        _recovery = null;
    }

    private async Task PrepareAsync()
    {
        if (_prepared) return;
        await _platform.EnsureAsync(Env, _broker.HasPartitions
            ? [Topic, Topic + ".dlq", RequestTopic, RequestTopic + ".dlq", "lab.inbox"]
            : [Topic, Topic + ".dlq", RequestTopic, RequestTopic + ".dlq"]);
        if (_pattern == "rpc")
        {
            _hub.Groups["receitas"] = await _broker.FreshGroupAsync(Env, RequestTopic, "receitas");
        }
        else
        {
            _hub.Groups["A"] = await _broker.FreshGroupAsync(Env, Topic, "painel");
            _hub.Groups["B"] = await _broker.FreshGroupAsync(Env, Topic, "qualidade");
        }

        _hub.OnLine = Count;
        _prepared = true;
    }

    private void Count(Hub.Member member, WorkerLine line)
    {
        if (line.T == "fail") Interlocked.Increment(ref _errors);
        if (line.T == "dlq")
        {
            Interlocked.Increment(ref _dead);
            if (member.Group == "A") Interlocked.Increment(ref _deadMain);
        }

        if (line.T != "msg" || line.Body is null || _pattern == "rpc") return;
        Interlocked.Increment(ref _delivered);
        if (!_done.TryAdd($"{member.Group}|{line.Body}", true))
        {
            Interlocked.Increment(ref _repeated);
            return;
        }

        if (_sentAt.TryGetValue(line.Body, out var start))
        {
            _delays.Enqueue(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
        }

        var parts = line.Body.Split(' ');
        var owned = $"{member.Group}|{parts[0]}";
        _owner[owned] = member.Name;
        if (_failure is { } failure && member.Name != failure.Name && failure.Keys.Contains(owned))
        {
            _failure = null;
            _recovery = Math.Round(Stopwatch.GetElapsedTime(failure.Since).TotalSeconds, 1);
            _hub.Say($"{member.Name} assumiu o trabalho de {failure.Name} ao fim de {_recovery:0.0} s");
        }

        if (parts.Length < 2 || !int.TryParse(parts[1].TrimStart('#'), out var number)) return;
        var key = $"{member.Group}|{parts[0]}";
        if (_highest.TryGetValue(key, out var highest) && number < highest) Interlocked.Increment(ref _outOfOrder);
        else _highest[key] = number;
    }

    private void Failed(Hub.Member victim)
    {
        _recovery = null;
        // Em Shared não há "dono" de cada máquina: não há nada para assumir.
        var keys = _mode == "shared" ? [] : _owner.Where(o => o.Value == victim.Name).Select(o => o.Key).ToHashSet();
        _failure = keys.Count == 0 ? null : new(victim.Name, keys, Stopwatch.GetTimestamp());
    }

    private async Task AddAsync(bool second)
    {
        await PrepareAsync();
        if (_hub.Members.Count(m => m.Alive) >= 6) throw new InvalidOperationException("Máximo de 6 programas.");
        var rpc = _pattern == "rpc";
        // O produtor liga-se já, para o primeiro envio não contar o tempo de ligação.
        if (!rpc) _sender ??= _platform.CreateSender(Env, Topic);
        var group = rpc ? "receitas" : second ? "B" : "A";
        var member = rpc
            ? _hub.Start("Receitas-", group, RequestTopic, respond: true)
            : _hub.Start(second ? "Qualidade-" : "Painel-", group, Topic, workMs: _workMs, mode: _mode);

        var clock = Stopwatch.StartNew();
        while (member.Status == "a ligar" && clock.Elapsed.TotalSeconds < 15) await Task.Delay(100);
        // No Kafka o grupo demora um momento a repartir as partições; só depois vale a pena enviar.
        await Task.Delay(_broker.HasPartitions ? 3500 : 700);
    }

    private async Task SendManyAsync(int count, bool error, int delay, string? machine = null)
    {
        if (_pattern != "pubsub") throw new InvalidOperationException("Neste modo use \"Fazer pedido\".");
        if (!_hub.Members.Any(m => m.Alive || m.Status == "congelado"))
            throw new InvalidOperationException("Ligue primeiro um programa.");
        await PrepareAsync();
        _sender ??= _platform.CreateSender(Env, Topic);
        // Envio espaçado, para se ver cada mensagem. Não bloqueia o ecrã.
        var sender = _sender;
        var numbers = Enumerable.Range(0, count).Select(_ => Interlocked.Increment(ref _sequence)).ToArray();
        _ = Task.Run(async () =>
        {
            foreach (var number in numbers)
            {
                await SendOneAsync(sender, number, error, delay, machine);
                await Task.Delay(machine is null ? 250 : 80);
            }
        });
    }

    private async Task SendOneAsync(ILabSender sender, int number, bool error, int delay, string? machine = null)
    {
        var key = machine ?? Machines[(number - 1) % Machines.Length];
        var body = $"{key} #{number}{(error ? " ERRO" : "")}";
        try
        {
            _sentAt[body] = Stopwatch.GetTimestamp();
            var lane = await sender.SendAsync(key, body, delay);
            _hub.Published(key, lane);
            if (error) _hub.Say($"enviada \"{body}\": quem a tratar vai falhar de propósito");
            if (delay > 0) _hub.Say($"enviada \"{body}\" para ser entregue daqui a {delay} s");
        }
        catch (Exception ex)
        {
            _sentAt.TryRemove(body, out _);
            _hub.Say($"não foi possível enviar: {ex.Message}");
        }
    }

    private void Flow(bool on)
    {
        if (!on)
        {
            _flow?.Cancel();
            _flow = null;
            return;
        }

        if (_flow is not null) return;
        if (_pattern != "pubsub" || _sender is null && !_hub.Members.Any(m => m.Alive))
            throw new InvalidOperationException("Ligue primeiro um programa.");
        _sender ??= _platform.CreateSender(Env, Topic);
        var sender = _sender;
        var stop = _flow = new CancellationTokenSource();
        _ = Task.Run(async () =>
        {
            try
            {
                // Limite de segurança: pára sozinho ao fim de 2 minutos.
                for (var i = 0; i < 400 && !stop.IsCancellationRequested; i++)
                {
                    await SendOneAsync(sender, Interlocked.Increment(ref _sequence), false, 0);
                    await Task.Delay(300, stop.Token);
                }
            }
            catch (OperationCanceledException)
            {
            }
            finally
            {
                if (_flow == stop) _flow = null;
            }
        });
    }

    private async Task AskAsync(bool invalid)
    {
        if (_pattern != "rpc" || !_hub.Members.Any(m => m.Alive))
            throw new InvalidOperationException("Ligue primeiro um serviço de receitas.");
        _requester ??= _broker.CreateBus(Env, new BusSpec("equipamento"));
        var lot = $"L{4700 + Interlocked.Increment(ref _sequence)}";
        var body = invalid ? $"{lot} INVALIDO" : lot;
        _hub.Published(lot);
        var clock = Stopwatch.StartNew();
        try
        {
            var reply = await _requester.RequestAsync(RequestTopic, body, TimeSpan.FromSeconds(5), lot);
            _delays.Enqueue(clock.Elapsed.TotalMilliseconds);
            Interlocked.Increment(ref _delivered);
            if (!reply.IsOk) Interlocked.Increment(ref _errors);
            _hub.Event(reply.IsOk ? "reply" : "fail", "broker", "src", lot);
            _hub.Say($"pedido {body} → resposta \"{reply.Body}\" em {clock.Elapsed.TotalMilliseconds:0} ms");
        }
        catch (RequestTimeoutException)
        {
            _hub.Say($"pedido {body} → sem resposta em 5 s");
        }
    }

    private async Task RewindAsync()
    {
        var alive = _hub.Members.Where(m => m.Alive && m.Status == "ativo").ToArray();
        if (alive.Length == 0 || _pattern != "pubsub") throw new InvalidOperationException("Ligue um programa e envie mensagens primeiro.");
        Flow(false);
        // No Kafka cada consumidor muda a sua posição; no Pulsar basta um pedir para a subscrição toda.
        var targets = _broker.HasPartitions ? alive : [.. alive.GroupBy(m => m.Group).Select(g => g.First())];
        foreach (var member in targets) await member.Process.StandardInput.WriteLineAsync("voltar 60");
        _hub.Say("voltar a ler os últimos 60 s");
    }

    public async ValueTask DisposeAsync()
    {
        Flow(false);
        await _hub.DisposeAsync();
    }
}
