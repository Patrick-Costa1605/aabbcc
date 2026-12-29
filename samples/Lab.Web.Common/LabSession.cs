using System.Diagnostics;
using System.Globalization;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

public sealed record Legend(string Text, string Tone = "");
public sealed record LineView(string Text, bool Repeated);
public sealed record InstanceView(string Name, string Group, string Status, string? Partitions, long Count, long Repeated,
    long Errors, int DelayMs, bool Failing, LineView[] Last);
public sealed record GroupView(string Name, long Received, long Pending, long Repeated, long OutOfOrder, FailureView? Failure);
/// <summary>Uma falha por resolver: há quantos segundos o trabalho dessa instância espera por outra.</summary>
public sealed record FailureView(string Who, double Seconds);
public sealed record PublishView(bool Running, int IntervalMs, long Sent, long[] Lanes, long DeadLetters, double? Delay, GroupView[] Groups, Legend Legend);
public sealed record RequestView(string Time, string Body, string Status, long Ms, string Detail);
public sealed record RequestsView(bool Running, long Ok, long Errors, long Timeouts, long? P50, long? P95, RequestView[] Last, Legend Legend);
public sealed record EventView(string Time, string Who, string Text, string Tone);
public sealed record LabView(string Broker, string Env, IReadOnlyList<string> Environments, bool? Connected, string Address,
    IReadOnlyList<LabMode> Modes, string Mode, string Commit, PublishView Publish, RequestsView Requests,
    InstanceView[] Instances, EventView[] Log);

/// <summary>
/// O laboratório: publicação e pedido-resposta ao mesmo tempo. Cada instância é um processo à parte;
/// cada botão faz uma coisa real no broker ou num desses processos.
/// </summary>
public sealed class LabSession : IDisposable
{
    private const int WorkMs = 200, MaxPerPanel = 6, DelaySeconds = 10;
    private const string Monitorizacao = "monitorizacao", Avarias = "avarias", Lotes = "lotes";
    private static readonly CultureInfo Pt = CultureInfo.GetCultureInfo("pt-PT");
    private static readonly string[] States = ["A produzir", "A produzir", "A produzir", "Parada: avaria", "Parada: sem material", "Em manutenção"];
    private static readonly Dictionary<string, (string Label, string Prefix)> Apps = new()
    {
        [Monitorizacao] = ("Monitorização da Fábrica", "M"),
        [Avarias] = ("Alertas de Avaria", "A"),
        [Lotes] = ("Configuração de Lotes", "C"),
    };

    private readonly ILabBroker _broker;
    private readonly ILabPlatform _platform;
    private readonly string _topic, _requestTopic;
    private readonly string[] _keys;
    private readonly Lock _gate = new();
    private readonly CancellationTokenSource _life = new();

    private readonly List<Instance> _instances = [];
    private readonly Dictionary<string, int> _counters = [];
    private readonly Dictionary<string, Group> _groups = [];
    private readonly Dictionary<string, long> _sent = [];      // corpo -> quando foi (ou será) entregue ao broker
    private readonly List<double> _delays = [];
    private readonly List<EventView> _log = [];
    private readonly List<RequestView> _results = [];
    private readonly List<long> _times = [];
    private readonly SemaphoreSlim _sendGate = new(1, 1);
    private Notice? _pubNotice, _reqNotice;
    private long[] _lanes = [0, 0, 0];
    private long _dead, _ok, _errors, _timeouts;
    private int _sequence, _lot, _interval = 500;
    private bool? _connected;
    private bool _ready, _measuring;
    private string _mode, _commit = "auto";
    private ILabSender? _sender;
    private ILabBus? _requester;
    private CancellationTokenSource? _publishing, _requesting;

    public string Env { get; private set; }

    private sealed record Notice(string Text, string Tone, long Since, int Seconds)
    {
        public bool Current => Stopwatch.GetElapsedTime(Since).TotalSeconds < Seconds;
    }

    private sealed record Failure(Instance Who, bool Frozen, HashSet<string> Keys, long Since);

    private sealed class Group
    {
        public required string RealName { get; init; }
        public required long Since { get; init; }
        public readonly HashSet<string> Done = [];
        public readonly Dictionary<string, int> Highest = [];
        public readonly Dictionary<string, Instance> Owner = [];   // quem tratou por último cada máquina
        public long Repeated, OutOfOrder;
        public Failure? Failure;
    }

    private sealed class Instance
    {
        public required string Name { get; init; }
        public required string App { get; init; }
        public required Process Process { get; init; }
        public string Status = "a ligar";
        public SortedSet<int> Partitions = [];
        public long Count, Repeated, Errors;
        public int DelayMs;
        public bool Failing;
        public readonly List<LineView> Last = [];
        public bool Alive => Status is not ("desligada" or "bloqueada");
    }

    public LabSession(ILabBroker broker, ILabPlatform platform, IConfiguration config)
    {
        (_broker, _platform) = (broker, platform);
        _topic = config["Lab:StateSubject"] ?? "lab.maquinas.estado";
        _requestTopic = config["Lab:LotSubject"] ?? "lab.lotes.configuracao";
        _keys = (config["Lab:Keys"] ?? "WB-07,DA-01,TST-02").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        _mode = platform.Modes[^1].Id == "keyshared" ? "keyshared" : platform.Modes[0].Id;
        Env = broker.Environments.Contains("Teste") ? "Teste" : broker.Environments[0];
        _ = Task.Run(CheckConnectionAsync);
    }

    private bool Kafka => _broker.HasPartitions;

    private async Task CheckConnectionAsync()
    {
        while (!_life.IsCancellationRequested)
        {
            bool ok;
            var env = Env;
            try { await _broker.DescribeAsync(env, [_topic]).WaitAsync(TimeSpan.FromSeconds(8)); ok = true; }
            catch (Exception) { ok = false; }
            if (env == Env) _connected = ok;
            try { await Task.Delay(5000, _life.Token); } catch (OperationCanceledException) { }
        }
    }

    // ------------------------------------------------------------------ o que o ecrã mostra

    public LabView State()
    {
        lock (_gate)
        {
            var now = Stopwatch.GetTimestamp();
            var groups = _groups.Where(g => g.Key != Lotes).Select(g => new GroupView(g.Key, g.Value.Done.Count,
                _sent.LongCount(m => m.Value >= g.Value.Since && m.Value <= now && !g.Value.Done.Contains(m.Key)),
                g.Value.Repeated, g.Value.OutOfOrder,
                g.Value.Failure is { } f ? new(f.Who.Name, Math.Round(Stopwatch.GetElapsedTime(f.Since).TotalSeconds)) : null)).ToArray();
            double? delay = _delays.Count == 0 ? null : Math.Round(_delays.TakeLast(200).Order().ElementAt(Math.Min(_delays.Count, 200) / 2));
            var times = _times.Order().ToArray();
            return new(_broker.Name, Env, _broker.Environments, _connected, _broker.Address(Env), _platform.Modes, _mode, _commit,
                new(_publishing is not null, _interval, _sent.Count, Kafka ? [.. _lanes] : [], _dead, delay, groups, PublishLegend(groups)),
                new(_requesting is not null, _ok, _errors, _timeouts,
                    times.Length == 0 ? null : times[times.Length / 2], times.Length == 0 ? null : times[(int)(times.Length * 0.95)],
                    [.. _results], RequestLegend()),
                [.. _instances.Select(i => new InstanceView(i.Name, i.App, i.Status,
                    Kafka && i.Status == "ativo" ? (i.Partitions.Count == 0 ? "nenhuma" : string.Join(", ", i.Partitions)) : null,
                    i.Count, i.Repeated, i.Errors, i.DelayMs, i.Failing, [.. i.Last]))],
                [.. _log]);
        }
    }

    private static string Join(IEnumerable<string> names)
    {
        var list = names.ToArray();
        return list.Length <= 1 ? string.Concat(list) : $"{string.Join(", ", list[..^1])} e {list[^1]}";
    }

    private Legend PublishLegend(GroupView[] groups)
    {
        if (_pubNotice is { Current: true } notice) return new(notice.Text, notice.Tone);

        var subs = _instances.Where(i => i.App != Lotes && i.Alive).ToArray();
        if (subs.Length == 0)
        {
            return groups.Any(g => g.Pending > 0)
                ? new($"Ninguém está a receber, mas nada se perde: o {_broker.Name} guarda as mensagens.", "warn")
                : new("Nenhuma aplicação está a receber. Junte uma instância.");
        }

        var late = groups.Where(g => g.Pending > 12 && subs.Any(i => i.App == g.Name) && !subs.Any(i => i.App == g.Name && i.Status == "a ligar")).ToArray();
        if (late.Length > 0)
        {
            var advice = Kafka ? "junte outra instância (trabalham 3 no máximo, uma por partição)"
                : _mode is "exclusive" or "failover" ? "neste modo só uma trabalha, mude para Shared ou Key_Shared" : "junte outra instância";
            return new($"{Join(late.Select(g => $"{Apps[g.Name].Label}: {g.Pending} em espera"))}. Chegam mais depressa do que são tratadas: {advice}.", "warn");
        }

        var parts = new List<string>();
        var joining = subs.Where(i => i.Status == "a ligar").Select(i => i.Name).ToArray();
        if (joining.Length > 0) return new($"{Join(joining)} a entrar{(Kafka ? ": o Kafka demora alguns segundos a repartir as partições" : "")}.");
        if (subs.Select(i => i.App).Distinct().Count() > 1) parts.Add("Cada aplicação recebe todas as mensagens.");
        foreach (var app in subs.GroupBy(i => i.App))
        {
            var working = app.Where(i => i.Status == "ativo" && (!Kafka || i.Partitions.Count > 0)).Select(i => i.Name).ToArray();
            var idle = app.Where(i => i.Status == "ativo" && Kafka && i.Partitions.Count == 0).Select(i => i.Name).ToArray();
            var waiting = app.Where(i => i.Status == "em espera").Select(i => i.Name).ToArray();
            var refused = app.Where(i => i.Status == "recusada").Select(i => i.Name).ToArray();
            var label = Apps[app.Key].Label;
            if (working.Length == 1 && parts.Count == 0) parts.Add($"{working[0]} trata de todas as mensagens.");
            if (working.Length > 1) parts.Add($"{Join(working)} dividem o trabalho entre si.");
            if (idle.Length > 0 && working.Length >= 3) parts.Add($"{Join(idle)} de reserva: no Kafka trabalham 3 no máximo, uma por partição.");
            if (waiting.Length > 0) parts.Add($"{Join(waiting)} de reserva, para o caso de a ativa falhar.");
            if (refused.Length > 0) parts.Add($"{Join(refused)} não entra: em Exclusive só pode haver uma.");
        }

        foreach (var g in groups.Where(g => g.Pending > 0 && subs.All(i => i.App != g.Name)))
            parts.Add($"{Apps[g.Name].Label} sem ninguém a ler: {g.Pending} à espera no {_broker.Name}.");
        if (parts.Count == 0) return new("A ligar as instâncias...");
        var disorder = groups.Sum(g => g.OutOfOrder);
        if (_mode == "shared" && disorder > 0) parts.Add($"{disorder} mensagens chegaram fora de ordem: é o preço do modo Shared.");

        if (_publishing is null && _sent.Count > 0 && groups.All(g => g.Pending == 0))
        {
            var repeated = groups.Sum(g => g.Repeated);
            return new($"Todas as mensagens foram tratadas, nenhuma se perdeu{(repeated > 0 ? $". {repeated} chegaram repetidas" : "")}.", "ok");
        }

        if (_publishing is null && _sent.Count == 0) parts.Add("Carregue em Publicar.");
        return new(string.Join(" ", parts));
    }

    private Legend RequestLegend()
    {
        if (_reqNotice is { Current: true } notice) return new(notice.Text, notice.Tone);
        var services = _instances.Where(i => i.App == Lotes && i.Alive).ToArray();
        if (services.Length == 0)
            return new("Ninguém está a responder.", _timeouts > 0 ? "warn" : "");

        var failing = services.Where(i => i.Failing).Select(i => i.Name).ToArray();
        var slow = services.Where(i => i.DelayMs > 0).ToArray();
        var parts = new List<string>();
        if (failing.Length > 0) parts.Add($"{Join(failing)} a responder com erro. A máquina sabe logo que falhou.");
        if (slow.Length > 0)
            parts.Add($"{Join(slow.Select(i => i.Name))} a responder devagar. Os pedidos fazem fila, e quem espera demais fica sem resposta.");
        if (parts.Count > 0) return new(string.Join(" ", parts), "warn");
        return new($"{Join(services.Select(i => i.Name))} {(services.Length > 1 ? "dividem os pedidos entre si" : "responde a todos os pedidos")}. Cada máquina recebe a resposta ao seu pedido.");
    }

    private void Log(string who, string text, string tone = "")
    {
        _log.Insert(0, new(DateTime.Now.ToString("HH:mm:ss"), who, text, tone));
        if (_log.Count > 200) _log.RemoveAt(200);
    }

    private void Tell(string app, string text, string tone, int seconds)
    {
        var notice = new Notice(text, tone, Stopwatch.GetTimestamp(), seconds);
        if (app == Lotes) _reqNotice = notice; else _pubNotice = notice;
    }

    // ------------------------------------------------------------------ ambiente e modos

    public async Task SetEnvAsync(string env)
    {
        if (!_broker.Environments.Contains(env)) throw new InvalidOperationException($"Ambiente desconhecido: {env}");
        await ResetAsync();
        Env = env;
        _connected = null;
    }

    public async Task ResetAsync()
    {
        _requesting?.Cancel();
        await ClearPublicationAsync();
        lock (_gate)
        {
            foreach (var instance in _instances) Kill(instance);
            _instances.Clear(); _counters.Clear(); _groups.Clear(); _log.Clear(); _results.Clear(); _times.Clear();
            _ok = _errors = _timeouts = 0;
            _requesting = null;
            _reqNotice = null;
        }

        if (_requester is not null) await _requester.DisposeAsync();
        _requester = null;
        _ready = false;
    }

    private async Task ClearPublicationAsync()
    {
        _publishing?.Cancel();
        await _sendGate.WaitAsync();
        try
        {
            if (_sender is not null) await _sender.DisposeAsync();
            _sender = null;
            lock (_gate)
            {
                foreach (var instance in _instances.Where(i => i.App != Lotes)) Kill(instance);
                _instances.RemoveAll(i => i.App != Lotes);
                _groups.Remove(Monitorizacao); _groups.Remove(Avarias);
                _counters.Remove(Monitorizacao); _counters.Remove(Avarias);
                _sent.Clear(); _delays.Clear();
                _lanes = [0, 0, 0];
                _dead = 0;
                _sequence = 0;
                _publishing = null;
                _pubNotice = null;
            }
        }
        finally { _sendGate.Release(); }
    }

    /// <summary>Muda o modo de leitura ou de confirmação e volta a ligar as mesmas instâncias, do zero.</summary>
    public async Task SetModeAsync(string? mode, string? commit)
    {
        if (mode is not null && _platform.Modes.All(m => m.Id != mode)) throw new InvalidOperationException("Modo desconhecido.");
        if (commit is not null && (!Kafka || commit is not ("auto" or "mensagem"))) throw new InvalidOperationException("Confirmação desconhecida.");
        string[] apps;
        bool running;
        lock (_gate)
        {
            apps = [.. _instances.Where(i => i.App != Lotes && i.Alive).Select(i => i.App)];
            running = _publishing is not null;
        }

        await ClearPublicationAsync();
        _mode = mode ?? _mode;
        _commit = commit ?? _commit;
        foreach (var app in apps) await AddAsync(app);
        if (running) await PublishAsync(_interval);
    }

    // ------------------------------------------------------------------ instâncias

    private async Task EnsureAsync()
    {
        if (_ready) return;
        List<string> topics = [_topic, _topic + Delivery.DeadLetterSuffix, _requestTopic, _requestTopic + Delivery.DeadLetterSuffix];
        if (Kafka) topics.Add("lab.inbox");
        await _platform.EnsureAsync(Env, topics);
        _ready = true;
    }

    public async Task AddAsync(string app)
    {
        if (!Apps.TryGetValue(app, out var info)) throw new InvalidOperationException("Aplicação desconhecida.");
        lock (_gate)
        {
            if (_instances.Count(i => i.Alive && (i.App == Lotes) == (app == Lotes)) >= MaxPerPanel)
                throw new InvalidOperationException($"Máximo de {MaxPerPanel} instâncias.");
        }

        await EnsureAsync();
        var topic = app == Lotes ? _requestTopic : _topic;
        if (!_groups.TryGetValue(app, out var group))
        {
            // Os serviços leem os pedidos anteriores ainda dentro do prazo; as outras aplicações só o que vier a partir de agora.
            var real = await _platform.CreateGroupAsync(Env, topic, app, fromNow: app != Lotes);
            group = new Group { RealName = real, Since = Stopwatch.GetTimestamp() };
            lock (_gate) _groups[app] = group;
        }

        string name;
        lock (_gate)
        {
            _counters[app] = _counters.GetValueOrDefault(app) + 1;
            name = info.Prefix + _counters[app];
        }

        var process = Worker.Start(new Dictionary<string, string>
        {
            ["kind"] = app == Lotes ? "respondedor" : "subscritor",
            ["env"] = Env, ["name"] = name, ["topic"] = topic, ["group"] = group.RealName,
            ["mode"] = _mode, ["commit"] = _commit, ["work"] = WorkMs.ToString(),
        });
        var instance = new Instance { Name = name, App = app, Process = process };
        lock (_gate)
        {
            // As que já terminaram dão lugar às novas.
            if (_instances.Count(i => i.App == app) >= 5 && _instances.Find(i => i.App == app && !i.Alive) is { } old)
            {
                Kill(old);
                _instances.Remove(old);
            }

            _instances.Add(instance);
            Log(name, $"entrou na aplicação {info.Label} (processo {process.Id})");
        }

        process.ErrorDataReceived += (_, _) => { }; // avisos das bibliotecas
        process.BeginErrorReadLine();
        _ = Task.Run(() => ReadAsync(instance, group));
    }

    private async Task ReadAsync(Instance instance, Group group)
    {
        while (await instance.Process.StandardOutput.ReadLineAsync() is { } text)
        {
            if (Worker.Parse(text) is { } line) lock (_gate) Apply(instance, group, line);
        }

        lock (_gate)
        {
            if (!instance.Alive || !_instances.Contains(instance)) return;
            instance.Status = "desligada";
            Log(instance.Name, "o processo terminou inesperadamente", "bad");
            Tell(instance.App, $"{instance.Name} terminou inesperadamente. O {_broker.Name} está ligado?", "bad", 10);
        }
    }

    private void Apply(Instance i, Group group, WorkerLine line)
    {
        if (!i.Alive && line.T is "part" or "status" or "revoked") return;
        switch (line.T)
        {
            case "part":
                i.Status = "ativo";
                i.Partitions.UnionWith(line.Partitions ?? []);
                Log(i.Name, i.Partitions.Count == 0 ? "ficou sem partições" : $"tem as partições {string.Join(", ", i.Partitions)}");
                break;
            case "revoked":
                i.Partitions.ExceptWith(line.Partitions ?? []);
                if (line.Partitions is { Length: > 0 }) Log(i.Name, $"largou as partições {string.Join(", ", line.Partitions)}");
                break;
            case "status" when line.Text is not null:
                var status = line.Text == "recusado" ? "recusada" : line.Text;
                if (status == i.Status) break;
                i.Status = status;
                Log(i.Name, status == "recusada" ? "recusada pelo broker; continua a tentar" : status, status == "recusada" ? "warn" : "");
                if (status == "recusada")
                    Tell(i.App, $"{i.Name} foi recusada: em Exclusive só uma instância pode estar ligada. Continua a tentar e entra se a outra sair.", "warn", 8);
                break;
            case "log":
                Log(i.Name, line.Text ?? "", "bad");
                break;
            case "msg" or "fail" when i.App == Lotes:
                i.Count++;
                if (line.T == "fail") i.Errors++;
                break;
            case "msg":
                Received(i, group, line);
                break;
            case "fail":
                i.Errors++;
                Log(i.Name, $"falhou {line.Body} ({line.Text})", "bad");
                Tell(i.App, $"{i.Name} falhou {line.Key} ({line.Text}). " + (Kafka
                    ? "Volta a tentar, e as mensagens que vêm atrás na mesma partição esperam."
                    : "Será entregue de novo mais tarde, e as outras continuam."), "warn", 5);
                break;
            case "dlq":
                _dead++;
                group.Done.Add(line.Body ?? "");
                Log(i.Name, $"desistiu de {line.Body}: foi para a fila de erros", "bad");
                Tell(i.App, $"Ao fim de 3 tentativas, {line.Key} foi posta de lado, na fila de erros. Não se perdeu e já não atrasa as outras.", "ok", 8);
                break;
        }
    }

    private void Received(Instance i, Group group, WorkerLine line)
    {
        var body = line.Body ?? "";
        if (!_sent.TryGetValue(body, out var sentAt)) return; // de outra sessão
        i.Count++;
        var repeated = !group.Done.Add(body);
        i.Last.Insert(0, new(body + (line.Source is null ? "" : $" · {line.Source}"), repeated));
        if (i.Last.Count > 4) i.Last.RemoveAt(4);

        var key = line.Key ?? "";
        if (group.Failure is { } failure && i != failure.Who && failure.Keys.Contains(key))
        {
            group.Failure = null;
            var seconds = Math.Round(Stopwatch.GetElapsedTime(failure.Since).TotalSeconds, 1);
            // Enviada depois da falha e recebida logo: a troca já estava feita, só faltava haver uma mensagem.
            var waited = sentAt > failure.Since && Stopwatch.GetElapsedTime(sentAt).TotalSeconds < 0.5;
            var text = $"assumiu o trabalho de {failure.Who.Name} {(waited ? "em menos de" : "ao fim de")} {seconds.ToString("0.0", Pt)} s";
            Log(i.Name, text, "ok");
            Tell(i.App, $"{i.Name} {text}." + (Kafka && _commit == "auto"
                ? $" Nada se perdeu, mas algumas mensagens podem chegar repetidas."
                : $" Nada se perdeu."), "ok", 12);
            // O que se faz à mão no laboratório não mexe na comparação.
            if (_measuring) ResultStore.Save(_broker.Name, failure.Frozen ? "recuperacao_bloqueada" : "recuperacao_desligada",
                new(seconds, null, null, Env, $"modo {_platform.Modes.First(m => m.Id == _mode).Name}", DateTimeOffset.Now));
        }

        group.Owner[key] = i;
        if (repeated)
        {
            i.Repeated++;
            group.Repeated++;
            return;
        }

        _delays.Add(Stopwatch.GetElapsedTime(sentAt).TotalMilliseconds);
        var number = int.Parse(body.Split('#', ' ')[2], CultureInfo.InvariantCulture);
        if (number < group.Highest.GetValueOrDefault(key)) group.OutOfOrder++;
        else group.Highest[key] = number;
    }

    /// <summary>Mede quanto tempo outra instância leva a assumir o trabalho de uma que falhou. Usa os processos do laboratório.</summary>
    public async Task MeasureRecoveryAsync(bool frozen)
    {
        await ResetAsync();
        if (_mode == "shared") _mode = "keyshared"; // em Shared não há trabalho com dono, logo nada para assumir
        await AddAsync(Monitorizacao);
        await AddAsync(Monitorizacao);
        await PublishAsync(300); // menos do que uma instância trata sozinha, para não medir também a fila
        async Task<string> UntilAsync(int seconds, Func<string?> check)
        {
            var clock = Stopwatch.StartNew();
            while (clock.Elapsed.TotalSeconds < seconds)
            {
                lock (_gate) if (check() is { } found) return found;
                await Task.Delay(100);
            }

            throw new InvalidOperationException($"A medição de falhas não terminou em {seconds} s.");
        }

        // Espera que as duas estejam ligadas e que a que vai falhar tenha trabalho seu.
        var target = await UntilAsync(40, () => _instances.All(i => i.Status is "ativo" or "em espera" or "recusada")
            ? _groups[Monitorizacao].Owner.Values.GroupBy(i => i).Where(g => g.Key.Count >= 5).MaxBy(g => g.Count())?.Key.Name : null);
        _measuring = true;
        try
        {
            await InstanceAsync(target, frozen ? "bloquear" : "desligar", 0);
            await UntilAsync(120, () => _groups[Monitorizacao].Failure is null ? "ok" : null);
        }
        finally { _measuring = false; _interval = 500; }

        await ResetAsync();
    }

    public async Task InstanceAsync(string name, string action, int n)
    {
        Instance target;
        lock (_gate)
        {
            target = _instances.Find(i => i.Name == name && (i.Alive || action == "retirar"))
                ?? throw new InvalidOperationException("Essa instância já não está ligada.");
        }

        switch (action)
        {
            case "retirar" when !target.Alive:
                lock (_gate) { Kill(target); _instances.Remove(target); }
                break;
            case "sair":
                await LeaveAsync(target);
                break;
            case "desligar" or "bloquear":
                lock (_gate) Fail(target, frozen: action == "bloquear");
                break;
            case "atraso" when target.App == Lotes:
                target.DelayMs = Math.Clamp(n, 0, 10000);
                await target.Process.StandardInput.WriteLineAsync($"atraso {target.DelayMs}");
                break;
            case "erro" when target.App == Lotes:
                target.Failing = n > 0;
                await target.Process.StandardInput.WriteLineAsync($"erro {(target.Failing ? 1 : 0)}");
                break;
            default:
                throw new InvalidOperationException("Ação desconhecida.");
        }
    }

    private void Fail(Instance target, bool frozen)
    {
        var others = _instances.Any(i => i != target && i.App == target.App && i.Alive);
        var group = _groups[target.App];
        // Em Shared as máquinas não têm dono: não há nada para assumir nem para medir.
        var keys = group.Owner.Where(o => o.Value == target).Select(o => o.Key).ToHashSet();
        group.Failure = keys.Count > 0 && others && _mode != "shared" ? new(target, frozen, keys, Stopwatch.GetTimestamp()) : null;

        if (frozen) ProcessFreezer.Freeze(target.Process); else Kill(target);
        target.Status = frozen ? "bloqueada" : "desligada";
        target.Partitions.Clear();
        Log(target.Name, frozen ? "bloqueou: ligada mas sem responder" : "desligada de repente", "bad");

        var what = frozen ? $"{target.Name} bloqueou: está ligada mas não responde." : $"{target.Name} foi desligada sem avisar.";
        var then = !others ? $" Não há outra instância: as mensagens ficam no {_broker.Name} à espera."
            : Kafka ? " O Kafka espera 10 segundos por um sinal dela antes de passar o trabalho a outra."
            : frozen ? " Como a ligação continua aberta, o Pulsar pode levar perto de um minuto a perceber."
            : " O Pulsar percebe logo, porque a ligação se fechou.";
        Tell(target.App, what + then, "bad", frozen && !Kafka ? 75 : 20);
    }

    private async Task LeaveAsync(Instance target)
    {
        lock (_gate)
        {
            _instances.Remove(target);
            Log(target.Name, "saiu e avisou");
            Tell(target.App, $"{target.Name} saiu e avisou: as outras ficam logo com o trabalho.", "ok", 8);
        }

        try
        {
            await target.Process.StandardInput.WriteLineAsync("sair");
            await target.Process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(8));
        }
        catch (Exception ex) when (ex is IOException or TimeoutException) { Kill(target); }
    }

    private static void Kill(Instance instance)
    {
        try { if (!instance.Process.HasExited) instance.Process.Kill(); }
        catch (InvalidOperationException) { /* já tinha terminado */ }
    }

    // ------------------------------------------------------------------ publicação

    /// <summary>Envia sem parar, uma mensagem a cada ms milissegundos; 0 pára.</summary>
    public async Task PublishAsync(int ms)
    {
        _publishing?.Cancel();
        if (ms <= 0) { _publishing = null; return; }
        await EnsureAsync();
        _interval = Math.Clamp(ms, 100, 5000);
        var stop = _publishing = CancellationTokenSource.CreateLinkedTokenSource(_life.Token);
        _ = Task.Run(async () =>
        {
            // Pára sozinho ao fim de 10 minutos, para não encher o servidor se ficar esquecido.
            var clock = Stopwatch.StartNew();
            try
            {
                while (clock.Elapsed.TotalMinutes < 10)
                {
                    await SendOneAsync("normal", stop.Token);
                    await Task.Delay(_interval, stop.Token);
                }
            }
            catch (OperationCanceledException) { return; }
            catch (Exception ex)
            {
                lock (_gate) { Log("Máquinas", $"não foi possível enviar: {ex.Message}", "bad"); Tell(Monitorizacao, $"Não foi possível enviar: {ex.Message}", "bad", 10); }
            }

            if (_publishing == stop) _publishing = null;
        });
    }

    public void SetRate(int ms) => _interval = Math.Clamp(ms, 100, 5000);

    public async Task SendAsync(string kind)
    {
        if (kind == "adiada" && !_platform.Modes.First(m => m.Id == _mode).AllowsDelay)
            throw new InvalidOperationException("A entrega adiada só funciona no Pulsar em modo Shared.");
        await EnsureAsync();
        await SendOneAsync(kind, _life.Token);
    }

    private async Task SendOneAsync(string kind, CancellationToken ct)
    {
        await _sendGate.WaitAsync(ct);
        try
        {
            ct.ThrowIfCancellationRequested();
            _sender ??= _platform.CreateSender(Env, _topic);
            var number = ++_sequence;
            var key = _keys[Random.Shared.Next(_keys.Length)];
            var body = $"{key} #{number} {(kind == "erro" ? "ERRO" : States[Random.Shared.Next(States.Length)])}";
            var delay = kind == "adiada" ? DelaySeconds : 0;
            lock (_gate) _sent[body] = Stopwatch.GetTimestamp() + delay * Stopwatch.Frequency;
            int lane;
            try { lane = await _sender.SendAsync(key, body, delay); }
            catch { lock (_gate) _sent.Remove(body); throw; }
            lock (_gate)
            {
                if (lane >= 0 && lane < _lanes.Length) _lanes[lane]++;
                if (kind == "normal") return;
                Log("Máquinas", kind == "erro" ? $"enviou {body}: quem a tratar vai falhar" : $"enviou {body}, para entregar daqui a {DelaySeconds} s");
                if (kind == "adiada") Tell(Monitorizacao, $"{key} #{number} já foi enviada, mas o Pulsar só a entrega daqui a {DelaySeconds} s.", "", DelaySeconds);
            }
        }
        finally { _sendGate.Release(); }
    }

    public async Task RewindAsync()
    {
        Instance[] targets;
        lock (_gate)
        {
            var active = _instances.Where(i => i.App != Lotes && i.Status == "ativo").ToArray();
            if (active.Length == 0 || _sent.Count == 0) throw new InvalidOperationException("Junte uma instância e envie mensagens primeiro.");
            // No Kafka cada instância muda a posição das suas partições; no Pulsar basta uma pedir pela subscrição toda.
            targets = Kafka ? active : [.. active.GroupBy(i => i.App).Select(g => g.First())];
            Log("Lab", "voltar a ler os últimos 30 s");
            Tell(Monitorizacao, $"A reler os últimos 30 segundos. O {_broker.Name} guarda as mensagens mesmo depois de lidas: aparecem como repetidas.", "", 10);
        }

        foreach (var target in targets) await target.Process.StandardInput.WriteLineAsync("voltar 30");
    }

    // ------------------------------------------------------------------ pedido-resposta

    /// <summary>Envia pedidos, um a cada 150 ms, sem esperar pela resposta do anterior; count 0 pára.</summary>
    public async Task RequestsAsync(int count, int timeout, bool invalid)
    {
        _requesting?.Cancel();
        if (count <= 0) { _requesting = null; return; }
        await EnsureAsync();
        count = Math.Min(count, 1000);
        var limit = TimeSpan.FromMilliseconds(Math.Clamp(timeout, 500, 30000));
        var first = _requester is null;
        var bus = _requester ??= _broker.CreateBus(Env, new BusSpec("equipamento"));
        var stop = _requesting = CancellationTokenSource.CreateLinkedTokenSource(_life.Token);
        _ = Task.Run(async () =>
        {
            var pending = new List<Task>();
            try
            {
                for (var i = 1; i <= count; i++)
                {
                    // O primeiro pedido de todos abre as ligações: vai sozinho e não entra nos tempos.
                    var opening = first && i == 1;
                    var ask = AskAsync(bus, invalid && i % 4 == 0, limit, opening, stop.Token);
                    if (opening) await ask;
                    pending.Add(ask);
                    await Task.Delay(150, stop.Token);
                }

                await Task.WhenAll(pending);
            }
            catch (OperationCanceledException) { }
            if (_requesting == stop) _requesting = null;
        });
    }

    private async Task AskAsync(ILabBus bus, bool invalid, TimeSpan limit, bool opening, CancellationToken ct)
    {
        var lot = $"L{4700 + Interlocked.Increment(ref _lot)}";
        var body = invalid ? $"{lot} INVALIDO" : lot;
        var clock = Stopwatch.StartNew();
        string status, detail;
        try
        {
            var reply = await bus.RequestAsync(_requestTopic, body, limit, lot, ct);
            (status, detail) = (reply.IsOk ? "ok" : "erro", reply.Body);
        }
        catch (RequestTimeoutException) { (status, detail) = ("sem-resposta", $"ninguém respondeu em {limit.TotalSeconds:0} s"); }
        catch (OperationCanceledException) { return; }
        catch (Exception ex) { (status, detail) = ("sem-resposta", ex.Message); }

        lock (_gate)
        {
            if (ct.IsCancellationRequested) return;
            if (status == "ok") _ok++; else if (status == "erro") _errors++; else _timeouts++;
            if (opening) detail += " (inclui abrir a ligação)";
            else if (status != "sem-resposta") _times.Add(clock.ElapsedMilliseconds);
            _results.Insert(0, new(DateTime.Now.ToString("HH:mm:ss"), body, status, clock.ElapsedMilliseconds, detail));
            if (_results.Count > 60) _results.RemoveAt(60);
        }
    }

    public void Dispose()
    {
        if (_life.IsCancellationRequested) return;
        _life.Cancel();
        lock (_gate) foreach (var instance in _instances) Kill(instance); // também as bloqueadas
    }
}
