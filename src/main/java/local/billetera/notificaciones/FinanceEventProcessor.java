package local.billetera.notificaciones;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.YearMonth;
import java.util.Objects;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import static local.billetera.notificaciones.KafkaEventEnvelope.*;

@Component
@org.springframework.context.annotation.DependsOn("migrations")
public final class FinanceEventProcessor {
    private static final String BUDGET_ALERT = "PresupuestoAlertaAlcanzada";
    enum Outcome { NOTIFIED, SUPPRESSED, DUPLICATE, REJECTED, IGNORED }

    private final KafkaEventInbox inbox;
    private final NotificationStore store;
    private final TransactionTemplate transaction;
    private final Clock clock;
    private final String topic;

    public FinanceEventProcessor(JdbcTemplate jdbc, TransactionTemplate tx, NotificationStore store, Clock clock, Environment environment) {
        this.inbox = new KafkaEventInbox(jdbc, clock, "finanzas-v1");
        this.store = store;
        this.transaction = new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
        this.transaction.setTimeout(10);
        this.clock = clock;
        this.topic = environment.getProperty("billetera.kafka.finanzas-topic","billetera.finanzas.eventos.v1");
    }

    Outcome process(ConsumerRecord<byte[],byte[]> record) {
        BudgetAlert alert;
        try {
            if (!topic.equals(record.topic())) throw new Invalid("UNEXPECTED_TOPIC");
            var envelope = KafkaEventEnvelope.parse(record.key(), record.value());
            if (!BUDGET_ALERT.equals(envelope.type())) return Outcome.IGNORED;
            alert = BudgetAlert.parse(envelope);
        } catch (Invalid exception) {
            return transaction.execute(status -> {
                inbox.reject(record, exception.getMessage());
                return Outcome.REJECTED;
            });
        }
        return transaction.execute(status -> {
            var event = alert.event();
            store.lock(event.owner());
            return switch (inbox.insert(record, event.id(), event.owner(), event.type(), alert.fingerprint())) {
                case DUPLICATE -> Outcome.DUPLICATE;
                case CONFLICT -> Outcome.REJECTED;
                case NEW -> store.saveBudgetAlert(event.owner(), event.resource(), alert.period(), alert.limit(), alert.spent(), clock.instant())
                        ? Outcome.NOTIFIED : Outcome.SUPPRESSED;
            };
        });
    }

    private record BudgetAlert(KafkaEventEnvelope event, YearMonth period, BigInteger limit, BigInteger spent,
                               UUID category, String alert, int threshold) {
        static BudgetAlert parse(KafkaEventEnvelope event) {
            var data = event.data();
            if (!"Presupuesto".equals(event.aggregate()) || !event.resource().equals(uuid(text(data,"presupuestoId"))))
                throw new Invalid("INVALID_AGGREGATE");
            String period = text(data,"periodo"), limit = text(data,"limite"), spent = text(data,"gastado");
            String alert = text(data,"alerta"), threshold = text(data,"umbralAlerta");
            if (!period.matches("[0-9]{4}-(0[1-9]|1[0-2])") || period.startsWith("0000")
                    || !limit.matches("[1-9][0-9]{0,11}") || !spent.matches("0|[1-9][0-9]{0,18}")
                    || !alert.matches("umbral|limite|excedido") || !threshold.matches("100|[1-9][0-9]?"))
                throw new Invalid("INVALID_BUDGET_ALERT");
            return new BudgetAlert(event, YearMonth.parse(period), new BigInteger(limit), new BigInteger(spent),
                    uuid(text(data,"categoriaId")), alert, Integer.parseInt(threshold));
        }
        String fingerprint() {
            return sha256((event.id() + "|" + event.owner() + "|" + event.type() + "|" + event.resource() + "|" + event.occurredAt()
                    + "|" + event.correlationId() + "|" + period + "|" + limit + "|" + spent + "|" + category + "|" + alert + "|" + threshold)
                    .getBytes(StandardCharsets.UTF_8));
        }
    }
}
