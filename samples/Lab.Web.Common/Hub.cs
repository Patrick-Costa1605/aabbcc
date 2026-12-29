using System.Diagnostics;

namespace Lab.Messaging.Web;

/// <summary>Um acontecimento para animar no ecrã. From/To: "src", "broker", "lane-0", "dlq" ou o nome de um consumidor.</summary>
public sealed record SceneEvent(long Id, string Type, string From, string To, string Text);

public sealed record Actor(string Name, string Group, string Status, string Info, long Count, string[] Last);

public sealed record Scene(string Source, long Sent, string BrokerTitle, string[] Lanes, long[] LaneCounts,
    Actor[] Actors, long Dlq, SceneEvent[] Events, string[] Story);

/// <summary>Tudo o que está no ecrã do cenário atual: consumidores (processos), envios e acontecimentos.</summary>
public sealed class Hub(ILabBroker broker) : IAsyncDisposable
{
    private readonly Lock _gate = new();
    private readonly List<Member> _members = [];
    private readonly List<SceneEvent> _events = [];
    private readonly List<string> _story = [];
    private readonly HashSet<string> _seen = [];
    private long _eventId, _sent, _dlq;
    private long[] _laneCounts = [0, 0, 0];
    private string _source = "Máquinas", _env = "Teste";

    /// <summary>Chamado por cada linha de um consumidor, para o cenário fazer as suas contas.</summary>
    public Action<Member, WorkerLine>? OnLine { get; set; }

    /// <summary>Nome real de cada grupo no broker (ver ILabBroker.FreshGroupAsync).</summary>
    public Dictionary<string, string> Groups { get; } = [];

    public sealed class Member
    {
        public required string Name { get; init; }
        public required string Group { get; init; }
        public required string Label { get; init; }
        public required Process Process { get; init; }
        public string Status = "a ligar";
        public int[] Partitions = [];
        public long Count;
        public readonly List<string> Last = [];
        public HashSet<string> Keys { get; } = [];
        public bool Alive => Status is not ("morto" or "saiu" or "congelado");
    }

    public Member[] Members
    {
        get { lock (_gate) return [.. _members]; }
    }

    public long Sent => Interlocked.Read(ref _sent);

    public async Task ResetAsync(string env, string source = "Máquinas")
    {
        foreach (var member in Members) await StopAsync(member);
        lock (_gate)
        {
            _members.Clear(); Groups.Clear(); _events.Clear(); _story.Clear(); _seen.Clear();
            _sent = _dlq = 0;
            _laneCounts = [0, 0, 0];
            _env = env;
            _source = source;
        }

        OnLine = null;
    }

    public void Say(string text)
    {
        lock (_gate)
        {
            _story.Add($"{DateTime.Now:HH:mm:ss}  {text}");
            if (_story.Count > 60) _story.RemoveAt(0);
        }
    }

    public void Event(string type, string from, string to, string text = "")
    {
        lock (_gate)
        {
            _events.Add(new(++_eventId, type, from, to, text));
            if (_events.Count > 250) _events.RemoveAt(0);
        }
    }

    public void CountSent() => Interlocked.Increment(ref _sent);

    public Member Start(string label, string group, string subject, bool respond = false, int workMs = 0, string? mode = null)
    {
        string name;
        lock (_gate) name = $"{label}{_members.Count(m => m.Label == label) + 1}";
        var process = Worker.Start(["--env", _env, "--name", name, "--subject", subject, "--group", Groups.GetValueOrDefault(group, group),
            "--kind", mode is not null ? "lab" : respond ? "resp" : "sub", "--work", workMs.ToString(),
            "--mode", mode ?? "-"]);
        var member = new Member { Name = name, Group = group, Label = label, Process = process };
        lock (_gate) _members.Add(member);
        Say($"arrancou o programa {name} (processo {process.Id})");
        process.ErrorDataReceived += (_, _) => { }; // avisos das bibliotecas
        process.BeginErrorReadLine();
        _ = Task.Run(() => ReadAsync(member));
        return member;
    }

    private async Task ReadAsync(Member member)
    {
        while (await member.Process.StandardOutput.ReadLineAsync() is { } text)
        {
            WorkerLine? line;
            try { line = Worker.Parse(text); } catch (System.Text.Json.JsonException) { continue; }
            if (line is null) continue;
            lock (_gate)
            {
                Apply(member, line);
            }

            OnLine?.Invoke(member, line);
        }

        if (member.Alive)
        {
            member.Status = "morto";
            Say($"o programa {member.Name} terminou");
        }
    }

    private void Apply(Member member, WorkerLine line)
    {
        var lane = Lane(line.Source);
        var from = broker.HasPartitions && lane >= 0 ? $"lane-{lane}" : "broker";
        switch (line.T)
        {
            case "status":
                if (member.Status is not ("morto" or "congelado" or "saiu") && member.Status != line.Text)
                {
                    member.Status = line.Text ?? member.Status;
                    Say($"{member.Name}: {(line.Text == "recusado" ? "recusado pelo broker (continua a tentar)" : line.Text)}");
                }

                break;
            case "log":
                Say($"{member.Name}: {line.Text}");
                break;
            case "part":
                member.Status = "ativo";
                if (broker.HasPartitions)
                {
                    member.Partitions = member.Partitions.Union(line.Partitions ?? []).Order().ToArray();
                    Say($"{member.Name} ficou com {(member.Partitions.Length == 0 ? "nenhuma partição (parado)" : "as partições " + string.Join(",", member.Partitions))}");
                }
                break;
            case "revoked":
                member.Partitions = member.Partitions.Except(line.Partitions ?? []).ToArray();
                if (line.Partitions is { Length: > 0 }) Say($"{member.Name} largou as partições {string.Join(",", line.Partitions)}");
                break;
            case "msg":
                member.Count++;
                var repeated = line.Id is not null && !_seen.Add($"{member.Group}|{line.Id}");
                if (line.Key is not null) member.Keys.Add(line.Key);
                member.Last.Insert(0, $"{line.Body}{(repeated ? "  (repetida)" : "")}");
                if (member.Last.Count > 14) member.Last.RemoveAt(14);
                Event(repeated ? "repeat" : "deliver", from, member.Name, line.Key ?? "");
                break;
            case "fail":
                Event("fail", from, member.Name, line.Key ?? "");
                Say($"{member.Name} falhou a processar \"{line.Body}\"");
                break;
            case "dlq":
                _dlq++;
                Event("dlq", member.Name, "dlq", line.Key ?? "");
                Say($"{member.Name} desistiu de \"{line.Body}\" e guardou-a na fila de erros");
                break;
        }
    }

    public static int Lane(string? source)
        => source is ['p', .. var rest] && int.TryParse(rest.Split('@')[0], out var n) ? n : -1;

    /// <summary>Regista uma mensagem publicada: anima da origem até ao broker (e à partição, no Kafka).</summary>
    public void Published(string key, int lane = -1)
    {
        CountSent();
        lock (_gate)
        {
            if (lane >= 0) _laneCounts[lane]++;
        }

        Event("send", "src", lane >= 0 ? $"lane-{lane}" : "broker", key);
    }

    /// <summary>Saída ordenada.</summary>
    public async Task StopAsync(Member member)
    {
        var wasAlive = member.Alive;
        member.Status = "saiu";
        member.Partitions = [];
        try
        {
            if (!member.Process.HasExited && wasAlive)
            {
                await member.Process.StandardInput.WriteLineAsync("sair");
                using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(8));
                await member.Process.WaitForExitAsync(limit.Token);
            }
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException or InvalidOperationException)
        {
        }

        if (!member.Process.HasExited) member.Process.Kill();
    }

    /// <summary>Mata o processo: não corre mais código nenhum dele.</summary>
    public void Kill(Member member)
    {
        member.Status = "morto";
        member.Partitions = [];
        if (!member.Process.HasExited) member.Process.Kill();
        Say($"{member.Name} foi morto (sem poder avisar ninguém)");
        Event("kill", member.Name, member.Name);
    }

    public void Freeze(Member member)
    {
        ProcessFreezer.Freeze(member.Process);
        member.Status = "congelado";
        Say($"{member.Name} congelou: está vivo, ligado, mas não responde");
        Event("kill", member.Name, member.Name);
    }

    public Scene Snapshot(Scene? native = null)
    {
        lock (_gate)
        {
            if (native is not null) return native with { Events = [.. _events], Story = [.. _story] };
            return new Scene(_source, Sent,
                broker.HasPartitions ? "Kafka: topic com 3 partições" : "Pulsar: topic com subscrições",
                broker.HasPartitions ? ["partição 0", "partição 1", "partição 2"] : [], broker.HasPartitions ? [.. _laneCounts] : [],
                _members.Select(m => new Actor(m.Name, m.Group, m.Status,
                    m.Status != "ativo" ? "" : broker.HasPartitions ? $"partições {(m.Partitions.Length == 0 ? "nenhuma" : string.Join(",", m.Partitions))}" : "ligado",
                    m.Count, [.. m.Last])).ToArray(),
                _dlq, [.. _events], [.. _story]);
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var member in Members)
        {
            if (!member.Process.HasExited) member.Process.Kill(); // também os congelados
        }

        await Task.CompletedTask;
    }
}
