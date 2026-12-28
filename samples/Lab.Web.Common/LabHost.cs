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
    public static void Run(string[] args, string url, Func<IConfiguration, ILabBroker> broker,
        Func<IConfiguration, NativeLab> native)
    {
        // A raiz é a pasta da aplicação, para o appsettings.json ser encontrado de qualquer sítio.
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { Args = args, ContentRootPath = AppContext.BaseDirectory });
        builder.WebHost.UseUrls(url);
        builder.Services.AddSingleton(_ => broker(builder.Configuration));
        builder.Services.AddSingleton(_ => native(builder.Configuration));
        builder.Services.AddSingleton<LabState>();
        builder.Services.AddSingleton<Scenarios>();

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
        api.MapGet("/state", (LabState s, Scenarios r) =>
        {
            var lab = s.Snapshot();
            return new
            {
                lab.Broker, lab.Env, lab.Environments, lab.Connected, lab.Bootstrap,
                Run = r.State(),
                Events = lab.Events,
            };
        });
        api.MapGet("/results", () => new { Kafka = ResultStore.Load("Kafka"), Pulsar = ResultStore.Load("Pulsar") });
        api.MapPost("/env/{env}", (string env, LabState s, Scenarios r) => Do(async () => { await r.CleanAsync(); await s.SetEnvAsync(env); }));
        api.MapPost("/run/{id}", (string id, Scenarios r) => Do(() => r.StartAsync(id)));
        api.MapPost("/stop", (Scenarios r) => Do(r.StopAsync));
        api.MapPost("/clean", (Scenarios r) => Do(r.CleanAsync));

        // Modo manual: mexer no que o cenário deixou ligado ("e se desligares agora?").
        Task<IResult> Manual(Scenarios r, Func<Task> action) => Do(() => r.Busy
            ? throw new InvalidOperationException("O cenário ainda está a correr. Espere ou carregue em Parar.")
            : action());
        api.MapPost("/manual/publish", (Scenarios r, LabState s, NativeLab n) => Manual(r, async () =>
        {
            if (n.Snapshot(s.Env).Running) await n.SendAsync(60);
            else for (var i = 0; i < 10; i++) await s.PublishOnceAsync();
        }));
        api.MapPost("/manual/requests", (Scenarios r, LabState s) => Manual(r, () => s.StartRequests(new RequestBatch(10, 200, 5000, 0))));
        api.MapPost("/manual/add/{group}", (string group, Scenarios r, LabState s, NativeLab n) => Manual(r, () =>
            n.Snapshot(s.Env).Running ? n.AddAsync()
            : group == "receitas" ? s.AddResponderAsync(group) : s.AddSubscriberAsync(group)));
        api.MapPost("/manual/remove", (Scenarios r, NativeLab n) => Manual(r, n.RemoveAsync));
        api.MapPost("/manual/crash/{name}", (string name, Scenarios r, LabState s) => Manual(r, () => s.CrashAsync(name)));
        api.MapPost("/manual/fail/{name}/{on:bool}", (string name, bool on, Scenarios r, LabState s) => Manual(r, () => s.SetFailing(name, on)));

        Console.WriteLine($"Laboratório {app.Services.GetRequiredService<ILabBroker>().Name}: {url}  (Ctrl+C para sair)");
        app.Run();
    }
}
