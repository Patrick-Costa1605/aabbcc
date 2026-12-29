using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

/// <summary>O que um consumidor conta ao programa principal, uma linha JSON de cada vez.</summary>
public sealed record WorkerLine(string T, string? Key = null, string? Body = null, string? Source = null,
    string? Id = null, int[]? Partitions = null, string? Text = null);

/// <summary>
/// Um consumidor como programa à parte, como numa fábrica: pode ser morto ou congelado a sério,
/// sem avisar ninguém. É o mesmo executável, arrancado com --worker.
/// </summary>
public static class Worker
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private static readonly Lock Output = new();

    public static WorkerLine? Parse(string line) => line.StartsWith('{') ? JsonSerializer.Deserialize<WorkerLine>(line, Json) : null;

    private static void Emit(WorkerLine line)
    {
        lock (Output) Console.Out.WriteLine(JsonSerializer.Serialize(line, Json));
    }

    public static async Task RunAsync(IConfiguration config, ILabBroker broker, ILabPlatform platform)
    {
        if (config["kind"] == "lab")
        {
            var commands = System.Threading.Channels.Channel.CreateUnbounded<string>();
            using var stop = new CancellationTokenSource();
            _ = Task.Run(async () =>
            {
                while (await Console.In.ReadLineAsync() is { } command && command != "sair") commands.Writer.TryWrite(command);
                stop.Cancel();
            });
            var settings = new ConsumerSettings(config["env"]!, config["name"]!, config["subject"]!, config["group"]!,
                config["mode"]!, int.Parse(config["work"] ?? "0"));
            await platform.ConsumeAsync(settings, Emit, commands.Reader, stop.Token);
            return;
        }

        var env = config["env"]!;
        var name = config["name"]!;
        var subject = config["subject"]!;
        var group = config["group"]!;
        var respond = config["kind"] == "resp";
        var work = int.Parse(config["work"] ?? "0");

        await using var bus = broker.CreateBus(env, new BusSpec(name)
        {
            // Cada plataforma na sua forma habitual: o Kafka confirma em lote a cada 5 s (padrão);
            // o Pulsar confirma mensagem a mensagem, sem esperar.
            PeriodicAck = broker.HasPartitions,
            RetryDelayMs = 1500,
            Assigned = list => Emit(new("part", Partitions: [.. list])),
            Revoked = list => Emit(new("revoked", Partitions: [.. list])),
            DeadLettered = (_, message, error) => Emit(new("dlq", message.Key, message.Body, message.Source, Text: error)),
        });

        async Task Handle(Envelope message, CancellationToken ct)
        {
            var id = message.Header(MessageHeaders.MessageId);
            if (message.Body.Contains("AVARIA", StringComparison.Ordinal))
            {
                Emit(new("fail", message.Key, message.Body, message.Source, id));
                throw new InvalidOperationException("base de dados indisponível (simulado)");
            }

            if (work > 0) await Task.Delay(work, ct);
            Emit(new("msg", message.Key, message.Body, message.Source, id));
        }

        await using var subscription = respond
            ? bus.Respond(subject, group, async (request, ct) =>
            {
                await Handle(request, ct);
                return request.Body.Contains("INVALIDO", StringComparison.Ordinal)
                    ? Reply.Error($"Lote inválido ({name})")
                    : Reply.Ok($"RCP-{request.Body.Sum(c => c) % 900 + 100} ({name})");
            })
            : bus.Subscribe(subject, group, Handle);

        if (!broker.HasPartitions)
        {
            await Task.Delay(1500); // o cliente Pulsar liga em segundo plano
            Emit(new("part", Partitions: []));
        }

        // "sair" (ou o programa principal desaparecer) = saída ordenada, a confirmar o que falta.
        while (await Console.In.ReadLineAsync() is { } command && command != "sair")
        {
        }
    }

    /// <summary>Arranca outro processo deste mesmo programa.</summary>
    public static Process Start(IEnumerable<string> args)
    {
        var info = new ProcessStartInfo(Environment.ProcessPath!)
        {
            RedirectStandardOutput = true,
            RedirectStandardInput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            StandardOutputEncoding = System.Text.Encoding.UTF8,
            CreateNoWindow = true,
        };
        // "dotnet App.dll" precisa da dll; o executável próprio não.
        if (Path.GetFileNameWithoutExtension(Environment.ProcessPath!).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
        {
            info.ArgumentList.Add(System.Reflection.Assembly.GetEntryAssembly()!.Location);
        }

        info.ArgumentList.Add("--worker");
        info.ArgumentList.Add("true");
        foreach (var arg in args) info.ArgumentList.Add(arg);
        return Process.Start(info)!;
    }
}
