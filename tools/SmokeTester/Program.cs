// Смоук-тест сквозного сценария «ВышМаркет».
//
// Проверяет:
//   1. создание счёта, пополнение, баланс;
//   2. параллельные пополнения не ломают учёт баланса;
//   3. создание заказа -> асинхронная оплата -> статус PAID;
//   4. двойная доставка одного и того же сообщения (Inbox) -> деньги списаны один раз;
//   5. повторное списание за уже оплаченный заказ (order_payments) -> баланс не меняется;
//   6. заказ при недостатке средств -> статус FAILED.
//
// Запуск: dotnet run --project tools/SmokeTester [ordersUrl] [paymentsUrl] [natsUrl]

using System.Net.Http.Json;
using System.Text.Json;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.Serializers.Json;
using NATS.Net;

const string paymentRequestedSubject = "payments.order.created";

// Уникальный префикс пользователя на каждый запуск: тест можно прогонять повторно без сброса базы.
var runId = $"{DateTime.UtcNow:yyyyMMddHHmmss}-{Random.Shared.Next(1000, 9999)}";
var user = $"smoke-{runId}";
var poorUser = $"poor-{runId}";

var ordersUrl = args.ElementAtOrDefault(0) ?? "http://localhost:8001";
var paymentsUrl = args.ElementAtOrDefault(1) ?? "http://localhost:8002";
var natsUrl = args.ElementAtOrDefault(2) ?? "nats://localhost:4222";

var json = new JsonSerializerOptions(JsonSerializerDefaults.Web);
var http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
var failures = 0;

void Check(bool ok, string name)
{
    Console.WriteLine($"{(ok ? "PASS" : "FAIL"),-4} {name}");
    if (!ok)
    {
        failures++;
    }
}

async Task<bool> WaitForHealthAsync(string baseUrl, TimeSpan timeout)
{
    var deadline = DateTime.UtcNow + timeout;
    while (DateTime.UtcNow < deadline)
    {
        try
        {
            var response = await http.GetAsync($"{baseUrl}/health");
            if (response.IsSuccessStatusCode)
            {
                return true;
            }
        }
        catch
        {
            // сервис ещё поднимается
        }

        await Task.Delay(500);
    }

    return false;
}

async Task<decimal> GetBalanceAsync(string userId)
{
    using var request = new HttpRequestMessage(HttpMethod.Get, $"{paymentsUrl}/api/accounts/balance");
    request.Headers.Add("X-User-Id", userId);
    var response = await http.SendAsync(request);
    response.EnsureSuccessStatusCode();
    var account = await response.Content.ReadFromJsonAsync<AccountDto>(json);
    return account!.Balance;
}

async Task<bool> WaitForBalanceAsync(string userId, decimal expected, TimeSpan timeout)
{
    var deadline = DateTime.UtcNow + timeout;
    while (DateTime.UtcNow < deadline)
    {
        if (await GetBalanceAsync(userId) == expected)
        {
            return true;
        }

        await Task.Delay(300);
    }

    return false;
}

async Task<AccountDto?> CreateAccountAsync(string userId)
{
    using var request = new HttpRequestMessage(HttpMethod.Post, $"{paymentsUrl}/api/accounts");
    request.Headers.Add("X-User-Id", userId);
    var response = await http.SendAsync(request);
    if (!response.IsSuccessStatusCode)
    {
        return null;
    }

    return await response.Content.ReadFromJsonAsync<AccountDto>(json);
}

async Task<AccountDto?> TopUpAsync(string userId, decimal amount)
{
    using var request = new HttpRequestMessage(HttpMethod.Post, $"{paymentsUrl}/api/accounts/topup");
    request.Headers.Add("X-User-Id", userId);
    request.Content = JsonContent.Create(new { amount }, options: json);
    var response = await http.SendAsync(request);
    if (!response.IsSuccessStatusCode)
    {
        return null;
    }

    return await response.Content.ReadFromJsonAsync<AccountDto>(json);
}

async Task<OrderDto?> CreateOrderAsync(string userId, object body)
{
    using var request = new HttpRequestMessage(HttpMethod.Post, $"{ordersUrl}/api/orders");
    request.Headers.Add("X-User-Id", userId);
    request.Content = JsonContent.Create(body, options: json);
    var response = await http.SendAsync(request);
    if (response.StatusCode != System.Net.HttpStatusCode.Accepted)
    {
        return null;
    }

    return await response.Content.ReadFromJsonAsync<OrderDto>(json);
}

async Task<string?> WaitForOrderStatusAsync(string userId, Guid orderId, TimeSpan timeout)
{
    var deadline = DateTime.UtcNow + timeout;
    while (DateTime.UtcNow < deadline)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, $"{ordersUrl}/api/orders/{orderId}");
        request.Headers.Add("X-User-Id", userId);
        var response = await http.SendAsync(request);
        if (response.IsSuccessStatusCode)
        {
            var order = await response.Content.ReadFromJsonAsync<OrderDto>(json);
            if (order is { Status: not "PENDING" })
            {
                return order.Status;
            }
        }

        await Task.Delay(300);
    }

    return null;
}

// Подготовка

Console.WriteLine("Waiting for services...");
var ready = await WaitForHealthAsync(ordersUrl, TimeSpan.FromSeconds(90))
            && await WaitForHealthAsync(paymentsUrl, TimeSpan.FromSeconds(90));
if (!ready)
{
    Console.WriteLine("FAIL services are not healthy");
    return 1;
}

await using var nats = new NatsClient(new NatsOpts
{
    Url = natsUrl,
    Name = "smoke-tester",
    ConnectTimeout = TimeSpan.FromSeconds(10),
});
var jetStream = nats.CreateJetStreamContext();

// Публикация без Nats-Msg-Id: брокер не дедуплицирует их сам, поэтому повторная доставка доходит до потребителя и проверяется его Inbox.
async Task PublishAsync(PaymentRequested message)
{
    await jetStream.PublishAsync(
        paymentRequestedSubject,
        message,
        NatsJsonSerializer<PaymentRequested>.Default,
        new NatsJSPubOpts(),
        null);
}

// Счёт и пополнение

var account = await CreateAccountAsync(user);
Check(account is not null, "create account");

var toppedUp = await TopUpAsync(user, 1000m);
Check(toppedUp?.Balance == 1000m, "top-up 1000 -> balance 1000");

// Параллельные пополнения

var parallelTopUps = await Task.WhenAll(
    Enumerable.Range(0, 20).Select(_ => TopUpAsync(user, 10m)));
Check(parallelTopUps.All(a => a is not null), "20 parallel top-ups all succeeded");
Check(await WaitForBalanceAsync(user, 1200m, TimeSpan.FromSeconds(10)),
    "balance after parallel top-ups is exactly 1200");

// Заказ и асинхронная оплата

var order = await CreateOrderAsync(user, new
{
    items = new[] { new { name = "Новогодняя ёлка", quantity = 1, price = 300m } },
});
Check(order is { Status: "PENDING" }, "order accepted synchronously as PENDING");

var paidStatus = order is null
    ? null
    : await WaitForOrderStatusAsync(user, order.Id, TimeSpan.FromSeconds(30));
Check(paidStatus == "PAID", "order became PAID asynchronously");
Check(await WaitForBalanceAsync(user, 900m, TimeSpan.FromSeconds(10)),
    "balance after payment is 900 (1200 - 300)");

// Двойная доставка одного сообщения (Inbox)

var duplicatedOrderId = Guid.NewGuid();
var duplicated = new PaymentRequested(
    Guid.NewGuid().ToString(), duplicatedOrderId, user, 100m, DateTime.UtcNow);

await PublishAsync(duplicated);
await PublishAsync(duplicated); // тот же message_id — «брокер доставил дважды»

Check(await WaitForBalanceAsync(user, 800m, TimeSpan.FromSeconds(10)),
    "duplicate message charged only once (800)");
await Task.Delay(TimeSpan.FromSeconds(3));
Check(await GetBalanceAsync(user) == 800m,
    "no second charge from the duplicate (still 800)");

// Повторное списание за уже оплаченный заказ

// Другой message_id, но тот же order_id: защита order_payments (PK по order_id).
var recharged = new PaymentRequested(
    Guid.NewGuid().ToString(), duplicatedOrderId, user, 100m, DateTime.UtcNow);
await PublishAsync(recharged);

await Task.Delay(TimeSpan.FromSeconds(3));
Check(await GetBalanceAsync(user) == 800m,
    "re-charge for the same order is rejected (still 800)");

// Недостаточно средств

await CreateAccountAsync(poorUser);
await TopUpAsync(poorUser, 10m);

var poorOrder = await CreateOrderAsync(poorUser, new { amount = 500m });
Check(poorOrder is { Status: "PENDING" }, "poor user order accepted as PENDING");

var failedStatus = poorOrder is null
    ? null
    : await WaitForOrderStatusAsync(poorUser, poorOrder.Id, TimeSpan.FromSeconds(30));
Check(failedStatus == "FAILED", "order with insufficient funds became FAILED");
Check(await GetBalanceAsync(poorUser) == 10m, "failed payment did not touch the balance");

// Итог

Console.WriteLine();
Console.WriteLine(failures == 0
    ? "ALL CHECKS PASSED"
    : $"{failures} CHECK(S) FAILED");
return failures == 0 ? 0 : 1;

// DTO

internal sealed record AccountDto(Guid Id, string UserId, decimal Balance);

internal sealed record OrderDto(Guid Id, string UserId, decimal Amount, string Status);

internal sealed record PaymentRequested(
    string MessageId,
    Guid OrderId,
    string UserId,
    decimal Amount,
    DateTime CreatedAtUtc);
