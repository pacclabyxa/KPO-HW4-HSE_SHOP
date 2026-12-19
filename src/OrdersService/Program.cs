// Orders Service: заказы и запуск асинхронной оплаты.
//
// Схема работы:
//   1. POST /api/orders создаёт заказ PENDING и строку outbox одной транзакцией;
//   2. OutboxDispatcher публикует запрос оплаты в JetStream;
//   3. PaymentResultConsumer получает результат и переводит заказ в PAID/FAILED.
//
// Во все запросы передаётся заголовок X-User-Id.

using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Net;
using OrdersService.Data;
using OrdersService.Domain;
using OrdersService.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddDbContext<OrdersDbContext>(options => options
    .UseNpgsql(
        builder.Configuration.GetConnectionString("Default")
        ?? "Host=localhost;Port=5432;Database=orders;Username=postgres;Password=vyshmarket")
    // snake_case, чтобы имена таблиц/колонок совпадали с сырым SQL (ON CONFLICT и т.п.)
    .UseSnakeCaseNamingConvention());

var natsUrl = builder.Configuration["NATS_URL"] ?? "nats://localhost:4222";
builder.Services.AddSingleton(_ => new NatsClient(new NatsOpts
{
    Url = natsUrl,
    Name = "orders-service",
    RetryOnInitialConnect = true,
}));
// CreateJetStreamContext() возвращает INatsJSContext, поэтому регистрируем конкретный NatsJSContext — его запрашивают диспетчер и консьюмеры.
builder.Services.AddSingleton<NatsJSContext>(sp =>
    (NatsJSContext)sp.GetRequiredService<NatsClient>().CreateJetStreamContext());

builder.Services.AddHostedService<OutboxDispatcher>();
builder.Services.AddHostedService<PaymentResultConsumer>();

var app = builder.Build();

await InitDatabaseAsync(app.Services);
await InitJetStreamAsync(app.Services);

app.UseSwagger();
app.UseSwaggerUI();

// API

app.MapPost("/api/orders", async (
    CreateOrderRequest request,
    HttpContext http,
    OrdersDbContext db,
    CancellationToken ct) =>
{
    var userId = ReadUserId(http);
    if (userId is null)
    {
        return Results.BadRequest(new { error = "header X-User-Id is required" });
    }

    decimal amount;
    if (request.Items is { Count: > 0 })
    {
        if (request.Items.Any(i => i.Quantity <= 0 || i.Price < 0))
        {
            return Results.BadRequest(new { error = "quantity must be > 0 and price must be >= 0" });
        }

        amount = request.Items.Sum(i => i.Quantity * i.Price);
    }
    else if (request.Amount is > 0)
    {
        amount = request.Amount.Value;
    }
    else
    {
        return Results.BadRequest(new { error = "provide non-empty items or a positive amount" });
    }

    if (amount <= 0)
    {
        return Results.BadRequest(new { error = "order amount must be positive" });
    }

    var now = DateTime.UtcNow;
    var order = new Order
    {
        Id = Guid.NewGuid(),
        UserId = userId,
        Amount = amount,
        Status = OrderStatus.Pending,
        CreatedAtUtc = now,
        UpdatedAtUtc = now,
    };

    var paymentRequested = new PaymentRequested(
        Guid.NewGuid().ToString(), order.Id, order.UserId, order.Amount, now);

    // Transactional Outbox: заказ и «намерение оплатить» фиксируются одной транзакцией; оплата уходит асинхронно — в ответ сразу PENDING.
    await using var tx = await db.Database.BeginTransactionAsync(ct);
    db.Orders.Add(order);
    db.OutboxMessages.Add(new OutboxMessage
    {
        Id = Guid.NewGuid(),
        MessageId = paymentRequested.MessageId,
        Subject = Bus.PaymentRequested,
        Payload = JsonSerializer.Serialize(paymentRequested),
        CreatedAtUtc = now,
    });
    await db.SaveChangesAsync(ct);
    await tx.CommitAsync(ct);

    return Results.Accepted($"/api/orders/{order.Id}", ToDto(order));
});

app.MapGet("/api/orders", async (HttpContext http, OrdersDbContext db, CancellationToken ct) =>
{
    var userId = ReadUserId(http);
    if (userId is null)
    {
        return Results.BadRequest(new { error = "header X-User-Id is required" });
    }

    var orders = await db.Orders
        .Where(o => o.UserId == userId)
        .OrderByDescending(o => o.CreatedAtUtc)
        .ToListAsync(ct);

    return Results.Ok(orders.Select(ToDto));
});

app.MapGet("/api/orders/{id:guid}", async (Guid id, HttpContext http, OrdersDbContext db, CancellationToken ct) =>
{
    var userId = ReadUserId(http);
    if (userId is null)
    {
        return Results.BadRequest(new { error = "header X-User-Id is required" });
    }

    var order = await db.Orders
        .FirstOrDefaultAsync(o => o.Id == id && o.UserId == userId, ct);

    return order is null ? Results.NotFound() : Results.Ok(ToDto(order));
});

app.MapGet("/health", () => Results.Ok(new { status = "ok", service = "orders" }));

app.Run();

// Вспомогательное

static string? ReadUserId(HttpContext http)
{
    var userId = http.Request.Headers["X-User-Id"].FirstOrDefault();
    return string.IsNullOrWhiteSpace(userId) ? null : userId;
}

static object ToDto(Order order) => new
{
    id = order.Id,
    userId = order.UserId,
    amount = order.Amount,
    status = order.Status,
    createdAtUtc = order.CreatedAtUtc,
    updatedAtUtc = order.UpdatedAtUtc,
};

// Инициализация при старте

static async Task InitDatabaseAsync(IServiceProvider services)
{
    for (var attempt = 1; ; attempt++)
    {
        try
        {
            await using var scope = services.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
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

            await jetStream.CreateOrUpdateConsumerAsync(Bus.Stream, new ConsumerConfig("orders-status")
            {
                DurableName = "orders-status",
                FilterSubject = Bus.PaymentResult,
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

// Запрос на создание заказа: либо список позиций, либо готовая сумма.
public sealed record CreateOrderRequest(List<OrderItemRequest>? Items, decimal? Amount);

public sealed record OrderItemRequest(string Name, int Quantity, decimal Price);
