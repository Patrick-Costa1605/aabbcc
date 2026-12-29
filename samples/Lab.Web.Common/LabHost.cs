using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.FileProviders;

namespace Lab.Messaging.Web;

/// <summary>Arranque comum às duas aplicações: segurança, páginas e API.</summary>
public static class LabHost
{
    public static void Run(string[] args, string url, Func<IConfiguration, ILabBroker> broker, Func<IConfiguration, ILabPlatform> platform)
    {
        // A raiz é a pasta da aplicação, para o appsettings.json ser encontrado de qualquer sítio.
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { Args = args, ContentRootPath = AppContext.BaseDirectory });

        // O mesmo executável serve de instância à parte (ver Worker).
        if (builder.Configuration["worker"] == "true")
        {
            Worker.RunAsync(builder.Configuration, broker(builder.Configuration), platform(builder.Configuration)).GetAwaiter().GetResult();
            return;
        }

        builder.WebHost.UseUrls(url);
        builder.Services.AddSingleton(_ => broker(builder.Configuration));
        builder.Services.AddSingleton(_ => platform(builder.Configuration));
        builder.Services.AddSingleton<LabSession>();
        builder.Services.AddSingleton<Measurements>();

        var app = builder.Build();

        // Ouvir só em localhost não chega: um site aberto no browser também consegue enviar pedidos para aqui.
        app.Use(async (context, next) =>
        {
            var request = context.Request;
            var origin = request.Headers.Origin.ToString();
            var localHost = request.Host.Host is "localhost" or "127.0.0.1";
            var foreign = !HttpMethods.IsGet(request.Method) && origin.Length > 0 && origin != $"{request.Scheme}://{request.Host}";
            if (!localHost || foreign)
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                return;
            }

            // Sem cache: depois de atualizar o código, o browser não pode misturar ficheiros antigos com novos.
            context.Response.Headers.CacheControl = "no-store";
            await next();
        });

        var files = new ManifestEmbeddedFileProvider(typeof(LabHost).Assembly, "wwwroot");
        app.UseDefaultFiles(new DefaultFilesOptions { FileProvider = files });
        app.UseStaticFiles(new StaticFileOptions { FileProvider = files });

        // Uma ação de cada vez: mudar de ambiente ou repor não se cruza com publicar ou juntar instâncias.
        var actions = new SemaphoreSlim(1, 1);
        async Task<IResult> Do(Func<Task> action)
        {
            await actions.WaitAsync();
            try
            {
                await action();
                return Results.Ok();
            }
            catch (Exception ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            finally
            {
                actions.Release();
            }
        }

        var api = app.MapGroup("/api");
        // O laboratório fica parado durante uma medição, para não estragar os números.
        Task<IResult> Lab(LabSession lab, Measurements m, Func<LabSession, Task> action) => Do(() => m.Status.Running
            ? throw new InvalidOperationException("Está a correr uma medição. Espere que termine.")
            : action(lab));

        api.MapGet("/state", (LabSession lab) => lab.State());
        api.MapPost("/env/{env}", (string env, LabSession lab, Measurements m) => Lab(lab, m, l => l.SetEnvAsync(env)));
        api.MapPost("/reset", (LabSession lab, Measurements m) => Lab(lab, m, l => l.ResetAsync()));
        api.MapPost("/mode/{mode}", (string mode, LabSession lab, Measurements m) => Lab(lab, m, l => l.SetModeAsync(mode, null)));
        api.MapPost("/commit/{commit}", (string commit, LabSession lab, Measurements m) => Lab(lab, m, l => l.SetModeAsync(null, commit)));
        api.MapPost("/add/{group}", (string group, LabSession lab, Measurements m) => Lab(lab, m, l => l.AddAsync(group)));
        api.MapPost("/instance/{name}/{action}", (string name, string action, int? n, LabSession lab, Measurements m)
            => Lab(lab, m, l => l.InstanceAsync(name, action, n ?? 0)));
        api.MapPost("/publish/{ms:int}", (int ms, LabSession lab, Measurements m) => Lab(lab, m, l => l.PublishAsync(ms)));
        api.MapPost("/rate/{ms:int}", (int ms, LabSession lab) => Do(() => { lab.SetRate(ms); return Task.CompletedTask; }));
        api.MapPost("/send/{kind}", (string kind, LabSession lab, Measurements m) => Lab(lab, m, l => l.SendAsync(kind)));
        api.MapPost("/rewind", (LabSession lab, Measurements m) => Lab(lab, m, l => l.RewindAsync()));
        api.MapPost("/requests", (int count, int timeout, bool invalid, LabSession lab, Measurements m)
            => Lab(lab, m, l => l.RequestsAsync(count, timeout, invalid)));

        // A página Comparação fala só com esta aplicação; esta fala com a outra.
        var other = (builder.Configuration["Lab:OtherUrl"] ?? "").TrimEnd('/');
        var http = new HttpClient(new HttpClientHandler { UseProxy = false }) { Timeout = TimeSpan.FromSeconds(3) };
        api.MapGet("/measure", (Measurements m) => m.Status);
        api.MapPost("/measure", (bool? falhas, Measurements m) => Do(() => { m.Start(falhas == true); return Task.CompletedTask; }));
        // O menu leva de uma aplicação à outra: diz onde está e se está aberta.
        api.MapGet("/other", async () =>
        {
            try { return new { Url = other, Open = (await http.GetAsync($"{other}/api/measure")).IsSuccessStatusCode }; }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or InvalidOperationException) { return new { Url = other, Open = false }; }
        });
        api.MapGet("/compare", async (Measurements m, ILabBroker b) =>
        {
            MeasureStatus? theirs;
            try { theirs = await http.GetFromJsonAsync<MeasureStatus>($"{other}/api/measure"); }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or InvalidOperationException or JsonException) { theirs = null; }
            var kafka = b.Name == "Kafka";
            return new
            {
                Here = b.Name,
                Kafka = new { Results = ResultStore.Load("Kafka"), Status = kafka ? m.Status : theirs },
                Pulsar = new { Results = ResultStore.Load("Pulsar"), Status = kafka ? theirs : m.Status },
            };
        });
        api.MapPost("/compare/{platform}", (string platform, bool? falhas, Measurements m, ILabBroker b) => Do(async () =>
        {
            if (platform == b.Name) { m.Start(falhas == true); return; }
            HttpResponseMessage response;
            try { response = await http.PostAsync($"{other}/api/measure?falhas={falhas == true}", null); }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
            {
                throw new InvalidOperationException($"A aplicação {platform} não está aberta em {other}.");
            }

            if (!response.IsSuccessStatusCode) throw new InvalidOperationException($"A aplicação {platform} recusou: já está a medir?");
        }));

        Console.WriteLine($"Laboratório {app.Services.GetRequiredService<ILabBroker>().Name}: {url}  (Ctrl+C para sair)");
        app.Lifetime.ApplicationStopping.Register(() => app.Services.GetRequiredService<LabSession>().Dispose());
        app.Run();
    }
}
