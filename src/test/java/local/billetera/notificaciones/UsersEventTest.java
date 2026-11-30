package local.billetera.notificaciones;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class UsersEventTest {
    static final String TOPIC = "billetera.usuarios.eventos.v1";
    static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }
    static String event(UUID owner, UUID id, String type, long version, boolean changed) {
        String data = type.equals("UsuarioRegistrado") ? "{}" : "{\"versionPreferencias\":\""+version+"\",\"zonaHorariaCambio\":"+changed+"}";
        return "{\"eventoId\":\""+id+"\",\"tipo\":\""+type+"\",\"versionEsquema\":1,\"ocurridoEn\":\"2026-11-29T08:00:00Z\","
                + "\"usuarioId\":\""+owner+"\",\"agregadoTipo\":\"Usuario\",\"agregadoId\":\""+owner+"\","
                + "\"correlacionId\":\"44444444-4444-4444-8444-444444444444\",\"datos\":"+data+"}";
    }
    @Test void validatesContractAndNormalizesKnownSemanticFields() {
        UUID owner = UUID.randomUUID(), id = UUID.randomUUID();
        String payload = event(owner,id,"PreferenciasActualizadas",9007199254740993L,true);
        var parsed = UsersEvent.parse(bytes(owner.toString()),bytes(payload));
        assertEquals(9007199254740993L,parsed.preferencesVersion());
        String compatible = payload.replace("{\"eventoId\"","{\"futureField\":42,\"eventoId\"").replace("08:00:00Z","08:00:00.000+00:00");
        assertEquals(parsed.fingerprint(),UsersEvent.parse(bytes(owner.toString()),bytes(compatible)).fingerprint());
        assertThrows(KafkaEventEnvelope.Invalid.class,() -> UsersEvent.parse(bytes(UUID.randomUUID().toString()),bytes(payload)));
        for (String invalid : new String[]{payload.replace("\"versionEsquema\":1","\"versionEsquema\":2"),
                payload.replace("9007199254740993","9223372036854775808"),payload.replace("9007199254740993","01"),
                payload.replace("\"zonaHorariaCambio\":true","\"zonaHorariaCambio\":null"),
                payload.replace("\"zonaHorariaCambio\":true","\"zonaHorariaCambio\":\"true\""),
                payload + " {}",payload.replace("\"versionEsquema\":1","\"versionEsquema\":1,\"versionEsquema\":1"),
                payload.replace("PreferenciasActualizadas","UnknownEvent"),payload.replace("08:00:00Z","08:00:00")}) {
            assertThrows(KafkaEventEnvelope.Invalid.class,() -> UsersEvent.parse(bytes(owner.toString()),bytes(invalid)));
        }
        assertThrows(KafkaEventEnvelope.Invalid.class,() -> UsersEvent.parse(bytes(owner.toString()),new byte[]{(byte)0xff}));
        assertThrows(KafkaEventEnvelope.Invalid.class,() -> UsersEvent.parse(bytes(owner.toString()),null));
        assertThrows(KafkaEventEnvelope.Invalid.class,() -> UsersEvent.parse(bytes(owner.toString()),new byte[65537]));
    }
}
