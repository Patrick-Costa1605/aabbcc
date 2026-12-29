using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

/// <summary>O que uma instância conta ao programa principal, uma linha JSON de cada vez.</summary>
public sealed record WorkerLine(string T, string? Key = null, string? Body = null, string? Source = null,
    int[]? Partitions = null, string? Text = null);

/// <summary>
/// Uma instância como programa à parte: pode ser morta ou bloqueada a sério, sem avisar ninguém.
/// É o mesmo executável, arrancado com --worker.
/// </summary>
public static class Worker
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private static readonly Lock Output = new();

    public static WorkerLine? Parse(string line)
    {
        try { return line.StartsWith('{') ? JsonSerializer.Deserialize<WorkerLine>(line, Json) : null; }
        catch (JsonException) { return null; }
    }

    private static void Emit(WorkerLine line)
    {
        lock (Output) Console.Out.WriteLine(JsonSerializer.Serialize(line, Json));
    }

    public static async Task RunAsync(IConfiguration config, ILabBroker broker, ILabPlatform platform)
    {
        string Value(string key) => config[key] ?? throw new InvalidOperationException($"Falta --{key}");

        // "sair" (ou o programa principal desaparecer) = saída ordenada.
        var commands = Channel.CreateUnbounded<string>();
        using var stop = new CancellationTokenSource();
        _ = Task.Run(async () =>
        {
            while (await Console.In.ReadLineAsync() is { } command && command != "sair") commands.Writer.TryWrite(command);
            stop.Cancel();
        });

        if (Value("kind") == "subscritor")
        {
            await platform.ConsumeAsync(new ConsumerSettings(Value("env"), Value("name"), Value("topic"), Value("group"),
                Value("mode"), Value("commit") == "mensagem", int.Parse(Value("work"))), Emit, commands.Reader, stop.Token);
            return;
        }

        await RespondAsync(Value("env"), Value("name"), Value("topic"), Value("group"), broker, commands.Reader, stop.Token);
    }

    private static async Task RespondAsync(string env, string name, string topic, string group, ILabBroker broker,
        ChannelReader<string> commands, CancellationToken ct)
    {
        var delay = 0;
        var failing = false;
        await using var bus = broker.CreateBus(env, new BusSpec(name)
        {
            Assigned = list => Emit(new("part", Partitions: [.. list])),
            Revoked = list => Emit(new("revoked", Partitions: [.. list])),
        });
        await using var subscription = bus.Respond(topic, group, async (request, token) =>
        {
            if (delay > 0) await Task.Delay(delay, token);
            var error = failing || request.Body.Contains("INVALIDO", StringComparison.Ordinal);
            Emit(new(error ? "fail" : "msg", request.Key, request.Body, request.Source));
            return error
                ? Reply.Error(failing ? $"{name} está a responder com erro" : "Lote inválido")
                : Reply.Ok($"Programa {request.Body.Sum(c => c) % 90 + 10}, {170 + request.Body.Sum(c => c) % 25} °C, {30 + request.Body.Sum(c => c) % 15} N · {name}");
        });

        try
        {
            if (!broker.HasPartitions)
            {
                await Task.Delay(1200, ct); // o cliente Pulsar liga em segundo plano
                Emit(new("status", Text: "ativo"));
            }

            await foreach (var command in commands.ReadAllAsync(ct))
            {
                if (command.StartsWith("atraso ", StringComparison.Ordinal)) delay = int.Parse(command[7..]);
                if (command.StartsWith("erro ", StringComparison.Ordinal)) failing = command[5..] == "1";
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>Arranca outro processo deste mesmo programa.</summary>
    public static Process Start(IReadOnlyDictionary<string, string> options)
    {
        var info = new ProcessStartInfo(Environment.ProcessPath!)
        {
            RedirectStandardOutput = true,
            RedirectStandardInput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            StandardOutputEncoding = Encoding.UTF8,
            CreateNoWindow = true,
        };
        // "dotnet App.dll" precisa da dll; o executável próprio não.
        if (Path.GetFileNameWithoutExtension(Environment.ProcessPath!).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
        {
            info.ArgumentList.Add(System.Reflection.Assembly.GetEntryAssembly()!.Location);
        }

        foreach (var (key, value) in options.Prepend(new("worker", "true")))
        {
            info.ArgumentList.Add($"--{key}");
            info.ArgumentList.Add(value);
        }

        return Process.Start(info)!;
    }
}
