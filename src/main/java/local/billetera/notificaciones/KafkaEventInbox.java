package local.billetera.notificaciones;

import java.sql.Timestamp;
import java.time.Clock;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;

/** Called inside the same database transaction as the event's effect. */
final class KafkaEventInbox {
    enum Status { NEW, DUPLICATE, CONFLICT }

    private final JdbcTemplate jdbc;
    private final Clock clock;
    private final String consumer;

    KafkaEventInbox(JdbcTemplate jdbc, Clock clock, String consumer) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.consumer = consumer;
    }

    Status insert(ConsumerRecord<byte[],byte[]> record, UUID id, UUID owner, String type, String fingerprint) {
        int inserted = jdbc.update("INSERT INTO eventos_procesados(consumidor,evento_id,usuario_id,tipo,huella_semantica,topico,particion,posicion,procesado_en) "
                + "VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(consumidor,evento_id) DO NOTHING", consumer, id, owner, type,
                fingerprint, record.topic(), record.partition(), record.offset(), Timestamp.from(clock.instant()));
        if (inserted > 0) return Status.NEW;
        String previous = jdbc.queryForObject("SELECT huella_semantica FROM eventos_procesados WHERE consumidor=? AND evento_id=?",
                String.class, consumer, id);
        if (fingerprint.equals(previous)) return Status.DUPLICATE;
        reject(record, "EVENT_ID_CONFLICT");
        return Status.CONFLICT;
    }

    void reject(ConsumerRecord<byte[],byte[]> record, String reason) {
        jdbc.update("INSERT INTO eventos_rechazados(consumidor,topico,particion,posicion,payload_sha256,clave_sha256,motivo,rechazado_en) "
                + "VALUES (?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING", consumer, record.topic(), record.partition(), record.offset(),
                KafkaEventEnvelope.sha256(record.value()), KafkaEventEnvelope.sha256(record.key()), reason, Timestamp.from(clock.instant()));
    }
}
