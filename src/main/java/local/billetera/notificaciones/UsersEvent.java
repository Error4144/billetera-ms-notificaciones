package local.billetera.notificaciones;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.UUID;

/** Validated projection of the v1 Users contract; compatible optional fields are ignored. */
public record UsersEvent(UUID id, UUID owner, String type, Instant occurredAt,
                         UUID correlationId, long preferencesVersion, boolean timeZoneChanged) {
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
            .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(20).maxStringLength(8192).maxNumberLength(32).build())
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    public static final class Invalid extends RuntimeException {
        private static final long serialVersionUID = 1L;
        public Invalid(String reason) { super(reason); }
    }
    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual()) throw new Invalid("INVALID_ENVELOPE");
        return value.textValue();
    }
    private static UUID uuid(String text) {
        try {
            UUID value = UUID.fromString(text);
            if (!value.toString().equalsIgnoreCase(text)) throw new IllegalArgumentException();
            return value;
        } catch (IllegalArgumentException exception) { throw new Invalid("INVALID_UUID"); }
    }
    private static String utf8(byte[] value) throws CharacterCodingException {
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
    }
    public static UsersEvent parse(byte[] key, byte[] payload) {
        if (key == null || key.length > 64 || payload == null || payload.length > 65536) throw new Invalid("INVALID_RECORD_SIZE");
        try {
            JsonNode root = JSON.readTree(utf8(payload));
            if (root == null || !root.isObject()) throw new Invalid("INVALID_ENVELOPE");
            JsonNode schema = root.get("versionEsquema");
            if (schema == null || !schema.isIntegralNumber() || !schema.canConvertToInt() || schema.intValue() != 1) throw new Invalid("UNSUPPORTED_SCHEMA");
            UUID id = uuid(text(root,"eventoId")), owner = uuid(text(root,"usuarioId"));
            if (!owner.equals(uuid(utf8(key)))) throw new Invalid("OWNER_KEY_MISMATCH");
            if (!"Usuario".equals(text(root,"agregadoTipo")) || !owner.equals(uuid(text(root,"agregadoId")))) throw new Invalid("INVALID_AGGREGATE");
            UUID correlation = uuid(text(root,"correlacionId"));
            OffsetDateTime occurred = OffsetDateTime.parse(text(root,"ocurridoEn"));
            if (!occurred.getOffset().equals(ZoneOffset.UTC) || occurred.getYear() < 1 || occurred.getYear() > 9999) throw new Invalid("INVALID_TIMESTAMP");
            JsonNode data = root.get("datos");
            if (data == null || !data.isObject()) throw new Invalid("INVALID_DATA");
            String type = text(root,"tipo");
            long version = 1;
            boolean changed = false;
            if ("PreferenciasActualizadas".equals(type)) {
                String decimal = text(data,"versionPreferencias");
                if (!decimal.matches("[1-9][0-9]{0,18}")) throw new Invalid("INVALID_PREFERENCE_VERSION");
                version = Long.parseLong(decimal);
                JsonNode flag = data.get("zonaHorariaCambio");
                if (flag == null || !flag.isBoolean()) throw new Invalid("INVALID_DATA");
                changed = flag.booleanValue();
            } else if (!"UsuarioRegistrado".equals(type)) { throw new Invalid("UNSUPPORTED_TYPE"); }
            return new UsersEvent(id,owner,type,occurred.toInstant(),correlation,version,changed);
        } catch (Invalid exception) { throw exception; }
        catch (IOException | IllegalArgumentException | java.time.DateTimeException exception) { throw new Invalid("INVALID_RECORD"); }
    }
    public String fingerprint() {
        // Known semantic fields normalize UUID spelling, JSON order and timestamp formatting.
        return sha256((id + "|" + owner + "|" + type + "|" + occurredAt + "|" + correlationId
                + "|" + preferencesVersion + "|" + timeZoneChanged).getBytes(StandardCharsets.UTF_8));
    }
    public static String sha256(byte[] value) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value == null ? new byte[]{0} : value)); }
        catch (NoSuchAlgorithmException exception) { throw new IllegalStateException(exception); }
    }
}
