// Payments Service: счета, пополнение, баланс и асинхронное списание за заказ.
//
// Схема работы:
//   1. синхронные сценарии: создание счёта, пополнение, просмотр баланса;
//   2. PaymentRequestConsumer получает запрос оплаты из JetStream и списывает
//      деньги ровно один раз на заказ (Inbox + order_payments + CAS);
//   3. OutboxDispatcher публикует результат оплаты обратно в Orders.
//
// Во все запросы передаётся заголовок X-User-Id.

using Microsoft.EntityFrameworkCore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Net;
using PaymentsService.Data;
using PaymentsService.Domain;
using PaymentsService.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddDbContext<PaymentsDbContext>(options => options
    .UseNpgsql(
        builder.Configuration.GetConnectionString("Default")
        ?? "Host=localhost;Port=5432;Database=payments;Username=postgres;Password=vyshmarket")
    // snake_case, чтобы имена таблиц/колонок совпадали с сырым SQL (ON CONFLICT и т.п.)
    .UseSnakeCaseNamingConvention());

var natsUrl = builder.Configuration["NATS_URL"] ?? "nats://localhost:4222";
builder.Services.AddSingleton(_ => new NatsClient(new NatsOpts
{
    Url = natsUrl,
    Name = "payments-service",
    RetryOnInitialConnect = true,
}));
// CreateJetStreamContext() возвращает INatsJSContext, поэтому регистрируем конкретный NatsJSContext — его запрашивают диспетчер и консьюмеры.
builder.Services.AddSingleton<NatsJSContext>(sp =>
    (NatsJSContext)sp.GetRequiredService<NatsClient>().CreateJetStreamContext());

builder.Services.AddHostedService<PaymentRequestConsumer>();
builder.Services.AddHostedService<OutboxDispatcher>();

var app = builder.Build();

await InitDatabaseAsync(app.Services);
await InitJetStreamAsync(app.Services);

app.UseSwagger();
app.UseSwaggerUI();

// API

// Создание счёта. Идемпотентно: повторный запрос возвращает существующий счёт.
app.MapPost("/api/accounts", async (HttpContext http, PaymentsDbContext db, CancellationToken ct) =>
{
    var userId = ReadUserId(http);
    if (userId is null)
    {
        return Results.BadRequest(new { error = "header X-User-Id is required" });
    }

    var now = DateTime.UtcNow;
    await db.Database.ExecuteSqlAsync(
        $"""
         INSERT INTO accounts (id, user_id, balance, created_at_utc)
         VALUES ({Guid.NewGuid()}, {userId}, 0, {now})
         ON CONFLICT (user_id) DO NOTHING
         """,
        ct);

    var account = await db.Accounts.AsNoTracking().FirstAsync(a => a.UserId == userId, ct);
    return Results.Ok(ToDto(account));
});

// Пополнение счёта. Атомарное инкрементирование: параллельные пополнения сериализуются на уровне строки в PostgreSQL и не теряются.
app.MapPost("/api/accounts/topup", async (
    TopUpRequest request,
    HttpContext http,
    PaymentsDbContext db,
    CancellationToken ct) =>
{
    var userId = ReadUserId(http);
    if (userId is null)
    {
        return Results.BadRequest(new { error = "header X-User-Id is required" });
    }

    if (request.Amount <= 0)
    {
        return Results.BadRequest(new { error = "amount must be positive" });
    }

    var updated = await db.Database.ExecuteSqlAsync(
        $"UPDATE accounts SET balance = balance + {request.Amount} WHERE user_id = {userId}",
        ct);

    if (updated == 0)
    {
        return Results.NotFound(new { error = "account not found" });
    }

    var account = await db.Accounts.AsNoTracking().FirstAsync(a => a.UserId == userId, ct);
    return Results.Ok(ToDto(account));
});

// Просмотр баланса.
app.MapGet("/api/accounts/balance", async (HttpContext http, PaymentsDbContext db, CancellationToken ct) =>
{
    var userId = ReadUserId(http);
    if (userId is null)
    {
        return Results.BadRequest(new { error = "header X-User-Id is required" });
    }

    var account = await db.Accounts.AsNoTracking().FirstOrDefaultAsync(a => a.UserId == userId, ct);
    return account is null
        ? Results.NotFound(new { error = "account not found" })
        : Results.Ok(ToDto(account));
});

app.MapGet("/health", () => Results.Ok(new { status = "ok", service = "payments" }));

app.Run();

// Вспомогательное

static string? ReadUserId(HttpContext http)
{
    var userId = http.Request.Headers["X-User-Id"].FirstOrDefault();
    return string.IsNullOrWhiteSpace(userId) ? null : userId;
}

static object ToDto(Account account) => new
{
    id = account.Id,
    userId = account.UserId,
    balance = account.Balance,
};

// Инициализация при старте

static async Task InitDatabaseAsync(IServiceProvider services)
{
    for (var attempt = 1; ; attempt++)
    {
        try
        {
            await using var scope = services.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
            await db.Database.EnsureCreatedAsync();
            Console.WriteLine("[init] database schema is ready");
            return;
        }
        catch (Exception ex) when (attempt < 30)
        {
            Console.WriteLine($"[init] database is not ready (attempt {attempt}): {ex.Message}");
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }
}

static async Task InitJetStreamAsync(IServiceProvider services)
{
    var jetStream = services.GetRequiredService<NatsJSContext>();
    var logger = services.GetRequiredService<ILoggerFactory>().CreateLogger("JetStreamInit");

    for (var attempt = 1; ; attempt++)
    {
        try
        {
            await jetStream.CreateOrUpdateStreamAsync(
                new StreamConfig(Bus.Stream, new[] { Bus.PaymentRequested, Bus.PaymentResult }));

            await jetStream.CreateOrUpdateConsumerAsync(Bus.Stream, new ConsumerConfig("payments-inbox")
            {
                DurableName = "payments-inbox",
                FilterSubject = Bus.PaymentRequested,
                AckPolicy = ConsumerConfigAckPolicy.Explicit,
                AckWait = TimeSpan.FromSeconds(30),
            });

            Console.WriteLine("[init] jetstream stream and consumer are ready");
            return;
        }
        catch (Exception ex) when (attempt < 30)
        {
            logger.LogWarning(ex, "JetStream is not ready (attempt {Attempt})", attempt);
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }
}

// DTO

// Пополнение счёта.
public sealed record TopUpRequest(decimal Amount);
