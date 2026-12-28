using Lab.Messaging.Web;

var builder = WebApplication.CreateBuilder(args);

// Só localhost: a interface não fica acessível a partir da rede.
var pulsar = string.Equals(builder.Configuration["Lab:Broker"], "Pulsar", StringComparison.OrdinalIgnoreCase);
var url = pulsar ? "http://localhost:5091" : "http://localhost:5090"; // portas diferentes: as duas lado a lado
builder.WebHost.UseUrls(url);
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

// Uma ação de cada vez: mudar de ambiente ou repor não se cruza com publicar ou juntar instâncias.
var actions = new SemaphoreSlim(1, 1);

app.UseDefaultFiles();
app.UseStaticFiles();

var api = app.MapGroup("/api");
api.MapGet("/state", (LabState s) => s.Snapshot());
api.MapGet("/activity", (long? after, LabState s) => s.Activity(after ?? 0));
api.MapPost("/commit-mode/{mode}", (string mode, LabState s) => Do(() => s.SetCommitMode(mode)));
api.MapPost("/env/{env}", (string env, LabState s) => Do(() => s.SetEnvAsync(env)));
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

Console.WriteLine($"Lab.Messaging.Web ({(pulsar ? "Pulsar" : "Kafka")}): {url}  (Ctrl+C para sair)");
app.Run();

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
