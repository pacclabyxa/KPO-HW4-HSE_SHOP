// Доменные типы Payments Service: счёт, inbox/outbox и журнал списаний.
//
// Здесь живут гарантии exactly-once: Inbox по message_id и журнал order_payments
// по order_id не дают списать деньги за заказ дважды.

namespace PaymentsService.Domain;

// Счёт пользователя. Баланс меняется только атомарными SQL-инструкциями.
public class Account
{
    public Guid Id { get; set; }
    public string UserId { get; set; } = "";
    public decimal Balance { get; set; }
    public DateTime CreatedAtUtc { get; set; }
}

// Transactional Inbox: первичный ключ по message_id превращает повторную доставку в no-op.
public class InboxMessage
{
    public string MessageId { get; set; } = "";
    public DateTime ProcessedAtUtc { get; set; }
}

// Журнал списаний по заказам: PK по order_id гарантирует ровно одно списание на заказ (effectively exactly-once).
public class OrderPayment
{
    public Guid OrderId { get; set; }
    public decimal Amount { get; set; }

    // PROCESSING | PAID | FAILED.
    public string Status { get; set; } = "";
    public DateTime ProcessedAtUtc { get; set; }
}

// Transactional Outbox для исходящих событий: пишется той же транзакцией, что и бизнес-операция.
public class OutboxMessage
{
    public Guid Id { get; set; }

    // Идентификатор сообщения — он же ключ идемпотентности в JetStream (Nats-Msg-Id).
    public string MessageId { get; set; } = "";

    public string Subject { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTime CreatedAtUtc { get; set; }

    // Не NULL = уже опубликовано, NULL = ждёт публикации.
    public DateTime? PublishedAtUtc { get; set; }
}

// Статусы заказа: PENDING -> PAID | FAILED.
public static class OrderStatus
{
    public const string Pending = "PENDING";
    public const string Paid = "PAID";
    public const string Failed = "FAILED";
}

// Исходы обработки платежа в поле PaymentResult.Outcome.
public static class PaymentOutcome
{
    public const string Paid = "PAID";
    public const string Failed = "FAILED";
}

// Шина сообщений: субъекты и stream JetStream одинаковы для обоих сервисов.
public static class Bus
{
    public const string Stream = "VYSHMARKET";

    // Orders -> Payments: «оплати этот заказ».
    public const string PaymentRequested = "payments.order.created";

    // Payments -> Orders: «оплата прошла / не прошла».
    public const string PaymentResult = "payments.order.result";
}

// Запрос на оплату (Orders -> Payments).
public sealed record PaymentRequested(
    string MessageId,
    Guid OrderId,
    string UserId,
    decimal Amount,
    DateTime CreatedAtUtc);

// Результат оплаты (Payments -> Orders).
public sealed record PaymentResult(
    string MessageId,
    Guid OrderId,
    string UserId,
    decimal Amount,
    string Outcome,
    string? Reason,
    DateTime CreatedAtUtc);

// Статус строки журнала списаний.
public static class PaymentStatus
{
    public const string Processing = "PROCESSING";
    public const string Paid = "PAID";
    public const string Failed = "FAILED";
}
