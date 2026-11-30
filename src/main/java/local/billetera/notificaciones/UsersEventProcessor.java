package local.billetera.notificaciones;

import java.time.Clock;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** All local effects, inbox and durable rejections commit before Kafka acknowledgement. */
@Component
@org.springframework.context.annotation.DependsOn("migrations")
public final class UsersEventProcessor {
    public static final String CONSUMER = "usuarios-v1";
    public enum Outcome { APPLIED, DUPLICATE, REJECTED }
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final NotificationStore store;
    private final KafkaEventInbox inbox;
    private final Clock clock;
    private final String topic;
    public UsersEventProcessor(JdbcTemplate jdbc, TransactionTemplate tx, NotificationStore store, Clock clock, Environment environment) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
        this.transaction.setTimeout(10);
        this.store = store; this.clock = clock;
        this.inbox = new KafkaEventInbox(jdbc, clock, CONSUMER);
        this.topic = environment.getProperty("billetera.kafka.usuarios-topic","billetera.usuarios.eventos.v1");
    }
    public Outcome process(ConsumerRecord<byte[],byte[]> record) {
        UsersEvent event;
        try {
            if (!topic.equals(record.topic())) throw new KafkaEventEnvelope.Invalid("UNEXPECTED_TOPIC");
            event = UsersEvent.parse(record.key(),record.value());
        } catch (KafkaEventEnvelope.Invalid exception) {
            return transaction.execute(status -> {
                inbox.reject(record, exception.getMessage());
                return Outcome.REJECTED;
            });
        }
        return transaction.execute(status -> {
            store.lock(event.owner());
            var statusInInbox = inbox.insert(record, event.id(), event.owner(), event.type(), event.fingerprint());
            if (statusInInbox == KafkaEventInbox.Status.DUPLICATE) return Outcome.DUPLICATE;
            if (statusInInbox == KafkaEventInbox.Status.CONFLICT) return Outcome.REJECTED;
            if ("UsuarioRegistrado".equals(event.type())) {
                for (var type : new String[]{"PRESUPUESTO_UMBRAL","VENCIMIENTO_PROXIMO","PAGO_VENCIDO"}) {
                    Integer parameter = type.equals("PRESUPUESTO_UMBRAL") ? Integer.valueOf(80)
                            : type.equals("VENCIMIENTO_PROXIMO") ? Integer.valueOf(3) : null;
                    jdbc.update("INSERT INTO reglas_alerta(usuario_id,tipo,activa,parametro,version,actualizada_en) VALUES (?,?,true,?,1,?) "
                            + "ON CONFLICT(usuario_id,tipo) DO NOTHING",event.owner(),type,parameter,java.sql.Timestamp.from(clock.instant()));
                }
            }
            // Registration initializes version 1 only when no newer preference observation exists.
            jdbc.update("INSERT INTO preferencias_observadas(usuario_id,version_minima,zona_horaria_cambio,evento_id,ocurrido_en,actualizada_en) "
                    + "VALUES (?,?,?,?,?,?) ON CONFLICT(usuario_id) DO UPDATE SET version_minima=EXCLUDED.version_minima,"
                    + "zona_horaria_cambio=EXCLUDED.zona_horaria_cambio,evento_id=EXCLUDED.evento_id,ocurrido_en=EXCLUDED.ocurrido_en,actualizada_en=EXCLUDED.actualizada_en "
                    + "WHERE preferencias_observadas.version_minima < EXCLUDED.version_minima",event.owner(),event.preferencesVersion(),
                    event.timeZoneChanged(),event.id(),java.sql.Timestamp.from(event.occurredAt()),java.sql.Timestamp.from(clock.instant()));
            return Outcome.APPLIED;
        });
    }
}
