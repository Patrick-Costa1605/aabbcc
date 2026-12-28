using Microsoft.Extensions.Configuration;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;

namespace Lab.Messaging.Web;

/// <summary>
/// Estado do laboratório: instâncias (subscritores e respondedores), publicador e pedidos.
/// Cada instância tem o seu próprio IMessageBus, como se fosse uma aplicação separada.
/// </summary>
public sealed class LabState : IAsyncDisposable
{
    private const int MaxInstances = 8;
    private static readonly string[] States = ["A produzir", "A produzir", "Parado", "A produzir", "Em manutenção"];

    private readonly ILabBroker _broker;
    private readonly IReadOnlyList<string> _expectedTopics;
    private readonly string _stateSubject;
    private readonly string _recipeSubject;
    private readonly string[] _keys;

    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly ConcurrentDictionary<string, Instance> _instances = new();
    private readonly ConcurrentDictionary<string, int> _nameCounters = new();
    private readonly Ring<EventDto> _events = new(5000);   // histórico da sessão (página Atividade)
    private readonly Ring<MeasureDto> _measures = new(200);
    private readonly ConcurrentDictionary<string, Handover> _handovers = new();
    private readonly ConcurrentDictionary<string, KeyHandover> _keyHandovers = new();
    private long _eventId;
    private volatile string _commitMode = "auto";           // "auto" (padrão do Kafka) ou "mensagem"
    private readonly Ring<RequestDto> _results = new(60);
    private readonly Ring<double> _latencies = new(1000);   // publicação -> processamento, em ms
    private long _deadLettered;
    private DateTimeOffset _sessionStart = DateTimeOffset.UtcNow;
    private readonly ConcurrentDictionary<string, long> _groupFailed = new();
    private readonly CancellationTokenSource _life = new();

    // Publicação
    private readonly object _pubLock = new();
    private ILabBus? _publisherBus;
    private CancellationTokenSource? _publishCts;
    private Task? _publishTask;
    private volatile int _publishInterval = 500;
    private long _pubIndex;
    private long _sent;
    private long _sendErrors;
    private ConcurrentDictionary<string, int> _seq = new();
    private ConcurrentDictionary<string, long> _groupReceived = new();
    private ConcurrentDictionary<string, long> _groupDuplicates = new();
    private ConcurrentDictionary<string, string> _seen = new(); // grupo|msg-id -> instância que a tratou primeiro

    // Pedido-resposta
    private readonly object _reqLock = new();
    private ILabBus? _requesterBus;
    private CancellationTokenSource? _requestCts;
    private Task? _requestTask;
    private long _lot;
    private long _reqOk;
    private long _reqErrors;
    private long _reqTimeouts;

    // Ligação
    private volatile int _connected; // 0 = a verificar, 1 = ligado, 2 = sem ligação
    private volatile Dictionary<string, int> _topics = new();

    public LabState(IConfiguration config, ILabBroker broker)
    {
        _broker = broker;
        _stateSubject = config["Lab:StateSubject"] ?? "lab.maquinas.estado";
        _recipeSubject = config["Lab:RecipeSubject"] ?? "lab.receitas.pedido";
        _keys = (config["Lab:Keys"] ?? "WB-07,DA-01,TST-02")
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        _expectedTopics = LabTopics.Topics(_stateSubject, _recipeSubject,
            _broker.HasPartitions ? config["Lab:InboxTopic"] ?? "lab.inbox" : null);
        Env = _broker.Environments.Contains("Teste") ? "Teste" : _broker.Environments[0];
        _ = Task.Run(() => HealthLoopAsync(_life.Token));
    }

    public string Env { get; private set; }

    private string Bootstrap => _broker.Address(Env);

    // ------------------------------------------------------------------ ambiente

    public async Task SetEnvAsync(string env)
    {
        var match = _broker.Environments.FirstOrDefault(k => k.Equals(env, StringComparison.OrdinalIgnoreCase))
            ?? throw new InvalidOperationException($"Ambiente desconhecido: {env}");
        if (match == Env)
        {
            return;
        }

        await StopAllAsync();
        ClearCounters();
        Env = match;
        _connected = 0;
        _topics = new();
        AddEvent("Lab", $"ambiente mudado para {Env} ({Bootstrap})");
    }

    public async Task SetupAsync()
    {
        var created = await _broker.EnsureAsync(Env, _expectedTopics);
        AddEvent("Lab", created.Count == 0 ? "os topics já existiam" : $"topics criados: {string.Join(", ", created)}");
        await RefreshTopicsAsync();
    }

    public async Task ResetAsync()
    {
        await StopAllAsync();
        ClearCounters();
        AddEvent("Lab", "laboratório reposto");
    }

    // ------------------------------------------------------------------ instâncias

    public async Task AddSubscriberAsync(string group)
    {
        await _gate.WaitAsync();
        try
        {
            var instance = NewInstance("subscritor", group, _commitMode);
            instance.Subscription = instance.Bus.Subscribe(_stateSubject, instance.Group, (message, _) =>
            {
                // Sobras de uma sessão anterior que o grupo ainda não tinha confirmado: confirma sem contar.
                if (message.Timestamp < _sessionStart)
                {
                    return Task.CompletedTask;
                }

                if (instance.Failing)
                {
                    Interlocked.Increment(ref instance.Errors);
                    throw new InvalidOperationException("base de dados indisponível (simulado)");
                }

                Interlocked.Increment(ref instance.Count);
                if (!_broker.HasPartitions && message.Key is not null)
                {
                    instance.Keys.TryAdd(message.Key, 0);
                    CheckKeyHandover(instance.Name, instance.Group, message.Key);
                }
                // Cada mensagem tem um identificador (msg-id): é assim que a aplicação reconhece
                // uma mensagem que já tinha tratado e que o Kafka voltou a entregar.
                var id = message.Header(MessageHeaders.MessageId) ?? Guid.NewGuid().ToString("N");
                var key = $"{instance.Group}|{id}";
                if (_seen.TryAdd(key, instance.Name))
                {
                    _groupReceived.AddOrUpdate(instance.Group, 1, (_, v) => v + 1);
                    _latencies.Add((DateTimeOffset.UtcNow - message.Timestamp).TotalMilliseconds);
                    instance.Last.Add($"{message.Body}  ·  {message.Source}");
                }
                else
                {
                    var first = _seen.TryGetValue(key, out var who) ? who : "?";
                    _groupDuplicates.AddOrUpdate(instance.Group, 1, (_, v) => v + 1);
                    Interlocked.Increment(ref instance.Duplicates);
                    instance.Last.Add($"{message.Body}  ·  {message.Source}  ·  repetida");
                    AddEvent(instance.Name, $"recebeu de novo {message.Body} ({message.Source}), já tratada por {first}", "repetida");
                }

                return Task.CompletedTask;
            });
            _instances[instance.Name] = instance;
            AddEvent(instance.Name, $"entrou no grupo {instance.Group} (confirmação {CommitLabel(instance.CommitMode)})");
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task AddResponderAsync(string group)
    {
        await _gate.WaitAsync();
        try
        {
            var instance = NewInstance("respondedor", group, "mensagem");
            instance.Subscription = instance.Bus.Respond(_recipeSubject, instance.Group, async (request, ct) =>
            {
                var delay = instance.DelayMs;
                if (delay > 0)
                {
                    await Task.Delay(delay, ct);
                }

                Interlocked.Increment(ref instance.Count);
                if (instance.Failing)
                {
                    Interlocked.Increment(ref instance.Errors);
                    instance.Last.Add($"{request.Body}  →  erro (serviço em falha)");
                    throw new InvalidOperationException($"Serviço de receitas em falha ({instance.Name})");
                }

                if (request.Body.Contains("INVALIDO", StringComparison.OrdinalIgnoreCase))
                {
                    Interlocked.Increment(ref instance.Errors);
                    instance.Last.Add($"{request.Body}  →  erro (lote inválido)");
                    throw new InvalidOperationException($"Lote inválido ({instance.Name})");
                }

                var recipe = $"RCP-{request.Body.Sum(c => c) % 900 + 100:000}";
                instance.Last.Add($"{request.Body}  →  {recipe}  ·  {request.Source}");
                return Reply.Ok($"{recipe} ({instance.Name})");
            });
            _instances[instance.Name] = instance;
            AddEvent(instance.Name, $"pronto a responder no grupo {instance.Group}");
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task RemoveAsync(string name)
    {
        if (!_instances.TryRemove(name, out var instance))
        {
            return;
        }

        StartHandover(instance, "saída");
        AddEvent(name, "a sair do grupo");
        await DisposeInstanceAsync(instance);
        AddEvent(name, "saiu");
    }

    public async Task CrashAsync(string name)
    {
        if (!_instances.TryRemove(name, out var instance))
        {
            return;
        }

        StartHandover(instance, "falha");
        AddEvent(name, "falha súbita: parou sem avisar o grupo", "falha");
        await instance.Bus.AbandonAsync();

        var note = instance.Kind == "subscritor" && instance.CommitMode == "auto"
            ? " As mensagens que tratou desde a última confirmação automática vão ser entregues de novo."
            : "";
        var detection = _broker.HasPartitions
            ? $"o grupo {instance.Group} só dá pela falha de {name} ao fim de cerca de 10 s (session.timeout.ms)."
            : $"o Pulsar dá pela ligação caída de {name} e volta a entregar ao grupo {instance.Group}.";
        AddEvent("Lab", detection + note, "falha");
    }

    public Task SetCommitMode(string mode)
    {
        _commitMode = mode.Equals("mensagem", StringComparison.OrdinalIgnoreCase) ? "mensagem" : "auto";
        AddEvent("Lab", $"novas instâncias de leitura com confirmação {CommitLabel(_commitMode)}");
        return Task.CompletedTask;
    }

    /// <summary>Eventos com Id maior que <paramref name="after"/>, do mais antigo para o mais recente.</summary>
    public ActivityDto Activity(long after)
    {
        var snapshot = Snapshot();
        var events = _events.Snapshot().Where(e => e.Id > after).Reverse().ToArray();
        return new ActivityDto(Env, Bootstrap, _commitMode, Interlocked.Read(ref _eventId), events,
            _measures.Snapshot().Reverse().ToArray(), snapshot.Publisher, snapshot.Requests with { Last = [] }, _broker.Name);
    }

    public Task SetDelay(string name, int ms)
    {
        Get(name).DelayMs = Math.Clamp(ms, 0, 60000);
        AddEvent(name, ms > 0 ? $"atraso de {ms} ms por pedido" : "sem atraso");
        return Task.CompletedTask;
    }

    public Task SetFailing(string name, bool on)
    {
        Get(name).Failing = on;
        AddEvent(name, on ? "passou a responder com erro" : "voltou a responder normalmente");
        return Task.CompletedTask;
    }

    // ------------------------------------------------------------------ publicação

    public Task StartPublisher(int intervalMs)
    {
        lock (_pubLock)
        {
            _publishInterval = Math.Clamp(intervalMs, 50, 10000);
            if (_publishTask is { IsCompleted: false })
            {
                return Task.CompletedTask;
            }

            _publisherBus ??= NewBus("PUB");
            _publishCts = new CancellationTokenSource();
            var ct = _publishCts.Token;
            _publishTask = Task.Run(async () =>
            {
                while (!ct.IsCancellationRequested)
                {
                    await PublishOneAsync(ct);
                    try
                    {
                        await Task.Delay(_publishInterval, ct);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            });
            AddEvent("PUB", $"a publicar a cada {_publishInterval} ms");
        }

        return Task.CompletedTask;
    }

    public async Task StopPublisherAsync()
    {
        Task? task;
        lock (_pubLock)
        {
            _publishCts?.Cancel();
            task = _publishTask;
            _publishTask = null;
        }

        if (task is not null)
        {
            try { await task; } catch (Exception) { /* a parar */ }
            AddEvent("PUB", "parou de publicar");
        }
    }

    public async Task PublishOnceAsync()
    {
        lock (_pubLock)
        {
            _publisherBus ??= NewBus("PUB");
        }

        await PublishOneAsync(CancellationToken.None);
    }

    private async Task PublishOneAsync(CancellationToken ct)
    {
        var index = Interlocked.Increment(ref _pubIndex) - 1;
        var key = _keys[(int)(index % _keys.Length)];
        var n = _seq.AddOrUpdate(key, 1, (_, v) => v + 1);
        var body = $"{key} #{n} {States[n % States.Length]}";
        try
        {
            await _publisherBus!.PublishAsync(_stateSubject, body, key, ct);
            Interlocked.Increment(ref _sent);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // a parar
        }
        catch (Exception ex)
        {
            Interlocked.Increment(ref _sendErrors);
            AddEvent("PUB", $"falhou o envio de {body}: {ex.Message}");
        }
    }

    // ------------------------------------------------------------------ pedido-resposta

    public Task StartRequests(RequestBatch batch)
    {
        lock (_reqLock)
        {
            if (_requestTask is { IsCompleted: false })
            {
                throw new InvalidOperationException("Já há pedidos em curso.");
            }

            var count = Math.Clamp(batch.Count, 1, 1000);
            var interval = Math.Clamp(batch.IntervalMs, 0, 10000);
            var timeout = TimeSpan.FromMilliseconds(Math.Clamp(batch.TimeoutMs, 200, 60000));
            var invalidEvery = Math.Max(0, batch.InvalidEvery);

            _requesterBus ??= NewBus("APP");
            _requestCts = new CancellationTokenSource();
            var ct = _requestCts.Token;
            var bus = _requesterBus;
            _requestTask = Task.Run(async () =>
            {
                for (var i = 1; i <= count && !ct.IsCancellationRequested; i++)
                {
                    var lot = $"L{4700 + Interlocked.Increment(ref _lot)}";
                    var body = invalidEvery > 0 && i % invalidEvery == 0 ? $"{lot} INVALIDO" : lot;
                    var watch = Stopwatch.StartNew();
                    string status;
                    string detail;
                    try
                    {
                        var reply = await bus.RequestAsync(_recipeSubject, body, timeout, lot, ct);
                        status = reply.IsOk ? "ok" : "erro";
                        detail = reply.Body;
                        if (reply.IsOk)
                        {
                            Interlocked.Increment(ref _reqOk);
                        }
                        else
                        {
                            Interlocked.Increment(ref _reqErrors);
                        }
                    }
                    catch (RequestTimeoutException)
                    {
                        status = "sem-resposta";
                        detail = $"nenhuma resposta em {timeout.TotalMilliseconds:0} ms";
                        Interlocked.Increment(ref _reqTimeouts);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        status = "erro";
                        detail = $"falha ao enviar: {ex.Message}";
                        Interlocked.Increment(ref _reqErrors);
                    }

                    _results.Add(new RequestDto(Now(), body, status, (int)watch.ElapsedMilliseconds, detail));
                    if (interval > 0 && i < count)
                    {
                        try { await Task.Delay(interval, ct); } catch (OperationCanceledException) { break; }
                    }
                }
            });
            AddEvent("APP", $"a enviar {count} pedidos (tempo limite {timeout.TotalMilliseconds:0} ms)");
        }

        return Task.CompletedTask;
    }

    /// <summary>Esquece os pedidos já feitos (o aquecimento), para não entrarem nas medidas.</summary>
    public void ClearRequestStats()
    {
        Interlocked.Exchange(ref _reqOk, 0);
        Interlocked.Exchange(ref _reqErrors, 0);
        Interlocked.Exchange(ref _reqTimeouts, 0);
        _results.Clear();
    }

    public async Task StopRequestsAsync()
    {
        Task? task;
        lock (_reqLock)
        {
            _requestCts?.Cancel();
            task = _requestTask;
            _requestTask = null;
        }

        if (task is not null)
        {
            try { await task; } catch (Exception) { /* a parar */ }
            AddEvent("APP", "pedidos parados");
        }
    }

    // ------------------------------------------------------------------ estado

    public StateDto Snapshot()
    {
        var ok = _results.Snapshot().Where(r => r.Status == "ok").Select(r => r.Ms).OrderBy(x => x).ToArray();
        int? Percentile(double q) => ok.Length == 0 ? null : ok[Math.Min(ok.Length - 1, (int)Math.Ceiling(q * ok.Length) - 1)];

        var groups = _groupReceived.Keys.Union(_groupDuplicates.Keys)
            .Union(_instances.Values.Where(i => i.Kind == "subscritor").Select(i => i.Group))
            .Distinct()
            .OrderBy(g => g)
            .ToDictionary(g => g, g => new GroupDto(_groupReceived.GetValueOrDefault(g), _groupDuplicates.GetValueOrDefault(g), _groupFailed.GetValueOrDefault(g)));

        var latencies = _latencies.Snapshot().OrderBy(x => x).ToArray();
        double? Latency(double q) => latencies.Length == 0 ? null
            : Math.Round(latencies[Math.Min(latencies.Length - 1, (int)Math.Ceiling(q * latencies.Length) - 1)], 1);

        return new StateDto(
            Env,
            Bootstrap,
            _broker.Environments.ToArray(),
            _connected == 0 ? null : _connected == 1,
            _topics,
            new PubDto(_publishTask is { IsCompleted: false }, _publishInterval, Interlocked.Read(ref _sent), Interlocked.Read(ref _sendErrors), groups, _commitMode,
                Latency(0.5), Latency(0.95), Interlocked.Read(ref _deadLettered)),
            new ReqDto(_requestTask is { IsCompleted: false }, Interlocked.Read(ref _reqOk), Interlocked.Read(ref _reqErrors),
                Interlocked.Read(ref _reqTimeouts), Percentile(0.5), Percentile(0.95), _results.Snapshot().Take(12).ToArray()),
            _instances.Values.OrderBy(i => i.Name, StringComparer.Ordinal).Select(i => new InstanceDto(
                i.Name, i.Kind, i.Group, i.Partitions, Interlocked.Read(ref i.Count), Interlocked.Read(ref i.Errors),
                i.DelayMs, i.Failing, i.Last.Snapshot().Take(4).ToArray(), Interlocked.Read(ref i.Duplicates), i.CommitMode)).ToArray(),
            _events.Snapshot().Take(30).ToArray(),
            _measures.Snapshot().Take(5).ToArray(),
            _broker.Name);
    }

    public async ValueTask DisposeAsync()
    {
        _life.Cancel();
        await StopAllAsync();
        _life.Dispose();
    }

    // ------------------------------------------------------------------ auxiliares

    private Instance NewInstance(string kind, string group, string commitMode)
    {
        group = string.IsNullOrWhiteSpace(group) ? "grupo" : group.Trim().ToLowerInvariant();
        if (_instances.Count >= MaxInstances)
        {
            throw new InvalidOperationException($"Máximo de {MaxInstances} instâncias.");
        }

        var prefix = group switch
        {
            "painel" => "P",
            "qualidade" => "Q",
            "receitas" => "R",
            _ => char.ToUpperInvariant(group[0]).ToString(),
        };
        var name = $"{prefix}{_nameCounters.AddOrUpdate(prefix, 1, (_, v) => v + 1)}";

        Instance? holder = null;
        var bus = NewBus(
            name,
            assigned: list =>
            {
                if (holder is not null) holder.Partitions = Format(list);
                CheckHandover(name, group, list);
            },
            revoked: _ => { if (holder is not null) holder.Partitions = ""; },
            commitMode: commitMode);
        holder = new Instance(name, kind, group, bus) { CommitMode = commitMode };
        return holder;
    }

    // ------------------------------------------------------------------ medição da passagem de partições

    /// <summary>Regista o momento em que uma instância sai ou falha, para medir quanto tempo o grupo demora a reagir.</summary>
    private void StartHandover(Instance instance, string reason)
    {
        var partitions = instance.Partitions.Split(',', StringSplitOptions.RemoveEmptyEntries)
            .Select(p => int.TryParse(p, out var n) ? n : -1).Where(n => n >= 0).ToHashSet();
        var others = _instances.Values.Any(i => i.Group == instance.Group && i.Name != instance.Name);
        if (!_broker.HasPartitions)
        {
            var keys = instance.Keys.Keys.ToHashSet(StringComparer.Ordinal);
            if (keys.Count > 0 && others)
            {
                _keyHandovers[instance.Group] = new KeyHandover(instance.Name, reason, NowMs(), keys);
            }

            return;
        }

        if (partitions.Count == 0 || !others)
        {
            return; // sem partições ou sem ninguém para as assumir: não há nada a medir
        }

        _handovers[instance.Group] = new Handover(instance.Name, reason, NowMs(), partitions);
    }

    private void CheckHandover(string name, string group, IReadOnlyList<int> assigned)
    {
        if (!_handovers.TryGetValue(group, out var h) || h.From == name)
        {
            return;
        }

        var taken = assigned.Where(h.Partitions.Contains).ToList();
        if (taken.Count == 0 || !_handovers.TryRemove(group, out _))
        {
            return;
        }

        var seconds = (NowMs() - h.StartedMs) / 1000.0;
        var text = seconds.ToString("0.0", CultureInfo.InvariantCulture).Replace('.', ',');
        _measures.Add(new MeasureDto(Now(), Env, group, h.From, h.Reason, name, Format(taken), Math.Round(seconds, 1)));
        AddEvent(name, $"assumiu as partições {Format(taken)} de {h.From} {text} s depois da {h.Reason}", "medida");
    }

    // Pulsar não tem partições aqui: mede-se até outra instância receber uma chave de quem saiu.
    private void CheckKeyHandover(string name, string group, string key)
    {
        if (!_keyHandovers.TryGetValue(group, out var h) || h.From == name || !h.Keys.Contains(key)
            || !_keyHandovers.TryRemove(group, out _))
        {
            return;
        }

        var seconds = (NowMs() - h.StartedMs) / 1000.0;
        var text = seconds.ToString("0.0", CultureInfo.InvariantCulture).Replace('.', ',');
        _measures.Add(new MeasureDto(Now(), Env, group, h.From, h.Reason, name, $"chave {key}", Math.Round(seconds, 1)));
        AddEvent(name, $"assumiu a chave {key} de {h.From} {text} s depois da {h.Reason}", "medida");
    }

    private ILabBus NewBus(string name, Action<IReadOnlyList<int>>? assigned = null, Action<IReadOnlyList<int>>? revoked = null, string commitMode = "mensagem")
        => _broker.CreateBus(Env, new BusSpec(name)
        {
            PeriodicAck = commitMode == "auto",
            Log = message => AddEvent(name, message),
            DeadLettered = (group, message, error) =>
            {
                Interlocked.Increment(ref _deadLettered);
                _groupFailed.AddOrUpdate(group, 1, (_, v) => v + 1);
                AddEvent(name, $"{message.Body} guardada na fila de erros do grupo {group}: {error}", "erro");
            },
            Assigned = list =>
            {
                assigned?.Invoke(list);
                AddEvent(name, $"partições atribuídas: {Format(list)}");
            },
            Revoked = list =>
            {
                revoked?.Invoke(list);
                AddEvent(name, $"partições retiradas: {Format(list)}");
            },
        });

    private Instance Get(string name)
        => _instances.TryGetValue(name, out var instance) ? instance : throw new InvalidOperationException($"Instância desconhecida: {name}");

    private async Task StopAllAsync()
    {
        await StopPublisherAsync();
        await StopRequestsAsync();

        foreach (var name in _instances.Keys.ToArray())
        {
            if (_instances.TryRemove(name, out var instance))
            {
                await DisposeInstanceAsync(instance);
            }
        }

        IMessageBus? publisher;
        IMessageBus? requester;
        lock (_pubLock)
        {
            publisher = _publisherBus;
            _publisherBus = null;
        }

        lock (_reqLock)
        {
            requester = _requesterBus;
            _requesterBus = null;
        }

        if (publisher is not null) await publisher.DisposeAsync();
        if (requester is not null) await requester.DisposeAsync();
    }

    private static async Task DisposeInstanceAsync(Instance instance)
    {
        try
        {
            if (instance.Subscription is not null)
            {
                await instance.Subscription.DisposeAsync();
            }
        }
        finally
        {
            await instance.Bus.DisposeAsync();
        }
    }

    private void ClearCounters()
    {
        Interlocked.Exchange(ref _pubIndex, 0);
        Interlocked.Exchange(ref _sent, 0);
        Interlocked.Exchange(ref _sendErrors, 0);
        Interlocked.Exchange(ref _reqOk, 0);
        Interlocked.Exchange(ref _reqErrors, 0);
        Interlocked.Exchange(ref _reqTimeouts, 0);
        _seq = new();
        _groupReceived = new();
        _groupDuplicates = new();
        _seen = new();
        _handovers.Clear();
        _keyHandovers.Clear();
        _latencies.Clear();
        Interlocked.Exchange(ref _deadLettered, 0);
        _groupFailed.Clear();
        _sessionStart = DateTimeOffset.UtcNow;
        _nameCounters.Clear();
        _results.Clear();
    }

    private async Task HealthLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            await RefreshTopicsAsync();
            try { await Task.Delay(5000, ct); } catch (OperationCanceledException) { break; }
        }
    }

    private async Task RefreshTopicsAsync()
    {
        try
        {
            var env = Env;
            var topics = await _broker.DescribeAsync(env, _expectedTopics);
            if (env != Env) return; // o ambiente mudou entretanto
            _topics = topics;
            _connected = 1;
        }
        catch (Exception)
        {
            _connected = 2;
        }
    }

    // Nomes legíveis na Atividade para os papéis internos.
    private void AddEvent(string who, string text, string? kind = null)
    {
        kind ??= who switch
        {
            "Lab" => "lab",
            "PUB" or "APP" => text.Contains("falhou", StringComparison.Ordinal) ? "erro" : "envio",
            _ when text.Contains("erro", StringComparison.OrdinalIgnoreCase)
                || text.Contains("falhou", StringComparison.Ordinal) => "erro",
            _ when text.StartsWith("partições", StringComparison.Ordinal)
                || text.Contains("grupo", StringComparison.Ordinal)
                || text == "saiu" => "grupo",
            _ => "instancia",
        };
        var now = DateTime.Now;
        _events.Add(new EventDto(
            Interlocked.Increment(ref _eventId),
            now.ToString("HH:mm:ss.fff", CultureInfo.InvariantCulture),
            new DateTimeOffset(now).ToUnixTimeMilliseconds(),
            Env,
            who switch
            {
                "PUB" => "Máquinas",
                "APP" => "Equipamento",
                _ => who,
            },
            text,
            kind));
    }

    private static string CommitLabel(string mode) => mode == "auto" ? "automática a cada 5 s" : "depois de cada mensagem";

    private static string Format(IReadOnlyList<int> partitions) => partitions.Count == 0 ? "" : string.Join(",", partitions);

    private static string Now() => DateTime.Now.ToString("HH:mm:ss", CultureInfo.InvariantCulture);

    private static long NowMs() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
}

/// <summary>Instância que saiu ou falhou e cujas partições ainda não foram assumidas por outra.</summary>
internal sealed record Handover(string From, string Reason, long StartedMs, HashSet<int> Partitions);

internal sealed record KeyHandover(string From, string Reason, long StartedMs, HashSet<string> Keys);

/// <summary>Uma instância simulada (como uma aplicação separada), com o seu próprio bus.</summary>
public sealed class Instance(string name, string kind, string group, ILabBus bus)
{
    public long Count;
    public long Errors;
    public long Duplicates;

    /// <summary>Chaves que esta instância já tratou (só usado em Pulsar).</summary>
    public ConcurrentDictionary<string, byte> Keys { get; } = new();

    /// <summary>"auto" (confirmação automática a cada 5 s) ou "mensagem" (depois de cada mensagem).</summary>
    public string CommitMode { get; init; } = "mensagem";

    public string Name { get; } = name;
    public string Kind { get; } = kind;
    public string Group { get; } = group;
    public ILabBus Bus { get; } = bus;
    public ISubscription? Subscription { get; set; }
    public volatile string Partitions = "";
    public volatile int DelayMs;
    public volatile bool Failing;
    public Ring<string> Last { get; } = new(8);
}

/// <summary>Lista circular simples, mais recentes primeiro.</summary>
public sealed class Ring<T>(int capacity)
{
    private readonly LinkedList<T> _items = new();

    public void Add(T item)
    {
        lock (_items)
        {
            _items.AddFirst(item);
            while (_items.Count > capacity)
            {
                _items.RemoveLast();
            }
        }
    }

    public T[] Snapshot()
    {
        lock (_items)
        {
            return [.. _items];
        }
    }

    public void Clear()
    {
        lock (_items)
        {
            _items.Clear();
        }
    }
}

public sealed record RequestBatch(int Count = 10, int IntervalMs = 500, int TimeoutMs = 3000, int InvalidEvery = 0);

public sealed record StateDto(
    string Env,
    string Bootstrap,
    string[] Environments,
    bool? Connected,
    Dictionary<string, int> Topics,
    PubDto Publisher,
    ReqDto Requests,
    InstanceDto[] Instances,
    EventDto[] Events,
    MeasureDto[] Measures,
    string Broker);

public sealed record PubDto(bool Running, int IntervalMs, long Sent, long Errors, Dictionary<string, GroupDto> Groups, string CommitMode,
    double? LatencyP50, double? LatencyP95, long DeadLettered);

public sealed record GroupDto(long Received, long Duplicates, long Failed);

public sealed record ReqDto(bool Running, long Ok, long Errors, long Timeouts, int? P50, int? P95, RequestDto[] Last);

public sealed record RequestDto(string Time, string Body, string Status, int Ms, string Detail);

public sealed record InstanceDto(
    string Name, string Kind, string Group, string Partitions, long Count, long Errors, int DelayMs, bool Failing, string[] Last,
    long Duplicates, string CommitMode);

/// <summary>Evento da Atividade. Kind: lab, envio, grupo, falha, medida, repetida, erro, instancia.</summary>
public sealed record EventDto(long Id, string Time, long Ms, string Env, string Who, string Text, string Kind);

/// <summary>Tempo entre uma instância sair/falhar e outra assumir as partições dela.</summary>
public sealed record MeasureDto(string Time, string Env, string Group, string From, string Reason, string To, string Partitions, double Seconds);

public sealed record ActivityDto(
    string Env, string Bootstrap, string CommitMode, long LastId, EventDto[] Events, MeasureDto[] Measures, PubDto Publisher, ReqDto Requests,
    string Broker);
