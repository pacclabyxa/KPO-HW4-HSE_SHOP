// Контекст базы данных Payments Service: счета, inbox, журнал списаний и outbox.
//
// Схема создаётся при старте через EnsureCreated, имена таблиц и колонок —
// snake_case (UseSnakeCaseNamingConvention в Program.cs), чтобы совпадать
// с сырым SQL: ON CONFLICT для Inbox и CAS-списание баланса.

using Microsoft.EntityFrameworkCore;
using PaymentsService.Domain;

namespace PaymentsService.Data;

public sealed class PaymentsDbContext(DbContextOptions<PaymentsDbContext> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();
    public DbSet<InboxMessage> InboxMessages => Set<InboxMessage>();
    public DbSet<OrderPayment> OrderPayments => Set<OrderPayment>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Account>(e =>
        {
            e.HasKey(a => a.Id);
            e.Property(a => a.UserId).IsRequired().HasMaxLength(100);
            e.HasIndex(a => a.UserId).IsUnique();
            e.Property(a => a.Balance).HasPrecision(18, 2);
        });

        modelBuilder.Entity<InboxMessage>(e =>
        {
            e.HasKey(m => m.MessageId);
            e.Property(m => m.MessageId).IsRequired().HasMaxLength(100);
        });

        modelBuilder.Entity<OrderPayment>(e =>
        {
            e.HasKey(p => p.OrderId);
            e.Property(p => p.Amount).HasPrecision(18, 2);
            e.Property(p => p.Status).IsRequired().HasMaxLength(20);
        });

        modelBuilder.Entity<OutboxMessage>(e =>
        {
            e.HasKey(m => m.Id);
            e.Property(m => m.MessageId).IsRequired().HasMaxLength(100);
            e.HasIndex(m => m.MessageId).IsUnique();
            e.Property(m => m.Subject).IsRequired().HasMaxLength(200);
            e.Property(m => m.Payload).IsRequired();
            e.HasIndex(m => m.PublishedAtUtc);
        });
    }
}
