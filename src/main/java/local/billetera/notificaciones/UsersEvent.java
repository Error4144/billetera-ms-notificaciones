package local.billetera.notificaciones;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import static local.billetera.notificaciones.KafkaEventEnvelope.*;

/** Validated projection of the v1 Users contract; compatible optional fields are ignored. */
public record UsersEvent(UUID id, UUID owner, String type, Instant occurredAt,
                         UUID correlationId, long preferencesVersion, boolean timeZoneChanged) {
    public static UsersEvent parse(byte[] key, byte[] payload) {
        var envelope = KafkaEventEnvelope.parse(key, payload);
        if (!"Usuario".equals(envelope.aggregate()) || !envelope.owner().equals(envelope.resource())) throw new Invalid("INVALID_AGGREGATE");
        long version = 1;
        boolean changed = false;
        if ("PreferenciasActualizadas".equals(envelope.type())) {
            String decimal = text(envelope.data(), "versionPreferencias");
            if (!decimal.matches("[1-9][0-9]{0,18}")) throw new Invalid("INVALID_PREFERENCE_VERSION");
            try { version = Long.parseLong(decimal); }
            catch (NumberFormatException exception) { throw new Invalid("INVALID_PREFERENCE_VERSION"); }
            JsonNode flag = envelope.data().get("zonaHorariaCambio");
            if (flag == null || !flag.isBoolean()) throw new Invalid("INVALID_DATA");
            changed = flag.booleanValue();
        } else if (!"UsuarioRegistrado".equals(envelope.type())) { throw new Invalid("UNSUPPORTED_TYPE"); }
        return new UsersEvent(envelope.id(), envelope.owner(), envelope.type(), envelope.occurredAt(), envelope.correlationId(), version, changed);
    }
    public String fingerprint() {
        // Known semantic fields normalize UUID spelling, JSON order and timestamp formatting.
        return sha256((id + "|" + owner + "|" + type + "|" + occurredAt + "|" + correlationId
                + "|" + preferencesVersion + "|" + timeZoneChanged).getBytes(StandardCharsets.UTF_8));
    }
}
