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
        api.MapGet("/state", (LabState s) => s.Snapshot());
        api.MapGet("/activity", (long? after, LabState s) => s.Activity(after ?? 0));
        api.MapPost("/commit-mode/{mode}", (string mode, LabState s) => Do(() => s.SetCommitMode(mode)));
        api.MapPost("/env/{env}", (string env, LabState s, NativeLab n) => Do(async () => { await n.StopAsync(); await s.SetEnvAsync(env); }));
        api.MapPost("/setup", (LabState s) => Do(s.SetupAsync));
        api.MapPost("/reset", (LabState s) => Do(s.ResetAsync));

        api.MapPost("/subscribers/{group}", (string group, LabState s) => Do(() => s.AddSubscriberAsync(group)));
        api.MapPost("/responders/{group}", (string group, LabState s) => Do(() => s.AddResponderAsync(group)));
        api.MapDelete("/instances/{name}", (string name, LabState s) => Do(() => s.RemoveAsync(name)));
        api.MapPost("/instances/{name}/crash", (string name, LabState s) => Do(() => s.CrashAsync(name)));
        api.MapPost("/instances/{name}/delay/{ms:int}", (string name, int ms, LabState s) => Do(() => s.SetDelay(name, ms)));
        api.MapPost("/instances/{name}/fail/{on:bool}", (string name, bool on, LabState s) => Do(() => s.SetFailing(name, on)));

        api.MapPost("/publisher/start/{ms:int}", (int ms, LabState s) => Do(() => s.StartPublisher(ms)));
        api.MapPost("/publisher/stop", (LabState s) => Do(s.StopPublisherAsync));
        api.MapPost("/publisher/once", (LabState s) => Do(s.PublishOnceAsync));

        api.MapPost("/requests", (RequestBatch batch, LabState s) => Do(() => s.StartRequests(batch)));
        api.MapPost("/requests/stop", (LabState s) => Do(s.StopRequestsAsync));

        var explore = api.MapGroup("/native");
        explore.MapGet("/state", (NativeLab n, LabState s) => n.Snapshot(s.Env));
        explore.MapPost("/start/{mode}", (string mode, NativeLab n, LabState s) => Do(() => n.StartAsync(s.Env, mode)));
        explore.MapPost("/stop", (NativeLab n) => Do(n.StopAsync));
        explore.MapPost("/consumers/add", (NativeLab n) => Do(n.AddAsync));
        explore.MapPost("/consumers/remove", (NativeLab n) => Do(n.RemoveAsync));
        explore.MapPost("/send/{count:int}", (int count, NativeLab n) => Do(() => n.SendAsync(count)));
        explore.MapPost("/reject", (NativeLab n) => Do(n.RejectNext));
        explore.MapPost("/rewind/{seconds:int}", (int seconds, NativeLab n) => Do(() => n.RewindAsync(seconds)));
        explore.MapPost("/delayed/{seconds:int}", (int seconds, NativeLab n) => Do(() => n.SendDelayedAsync(seconds)));

        Console.WriteLine($"Laboratório {app.Services.GetRequiredService<ILabBroker>().Name}: {url}  (Ctrl+C para sair)");
        app.Run();
    }
}
