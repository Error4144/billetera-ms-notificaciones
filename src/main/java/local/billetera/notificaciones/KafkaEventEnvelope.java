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
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.UUID;

record KafkaEventEnvelope(UUID id, UUID owner, String type, String aggregate, UUID resource,
                          Instant occurredAt, UUID correlationId, JsonNode data) {
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
            .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(20).maxStringLength(8192).maxNumberLength(32).build())
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    static final class Invalid extends RuntimeException {
        private static final long serialVersionUID = 1L;
        Invalid(String reason) { super(reason); }
    }

    static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual()) throw new Invalid("INVALID_ENVELOPE");
        return value.textValue();
    }

    static UUID uuid(String text) {
        try {
            UUID value = UUID.fromString(text);
            if (!value.toString().equalsIgnoreCase(text)) throw new IllegalArgumentException();
            return value;
        } catch (IllegalArgumentException exception) { throw new Invalid("INVALID_UUID"); }
    }

    private static String utf8(byte[] value) throws CharacterCodingException {
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
    }

    static KafkaEventEnvelope parse(byte[] key, byte[] payload) {
        if (key == null || key.length > 64 || payload == null || payload.length > 65536) throw new Invalid("INVALID_RECORD_SIZE");
        try {
            JsonNode root = JSON.readTree(utf8(payload));
            if (root == null || !root.isObject()) throw new Invalid("INVALID_ENVELOPE");
            JsonNode schema = root.get("versionEsquema");
            if (schema == null || !schema.isIntegralNumber() || !schema.canConvertToInt() || schema.intValue() != 1) throw new Invalid("UNSUPPORTED_SCHEMA");
            UUID id = uuid(text(root,"eventoId")), owner = uuid(text(root,"usuarioId"));
            if (!owner.equals(uuid(utf8(key)))) throw new Invalid("OWNER_KEY_MISMATCH");
            OffsetDateTime occurred = OffsetDateTime.parse(text(root,"ocurridoEn"));
            if (!occurred.getOffset().equals(ZoneOffset.UTC) || occurred.getYear() < 1 || occurred.getYear() > 9999) throw new Invalid("INVALID_TIMESTAMP");
            JsonNode data = root.get("datos");
            if (data == null || !data.isObject()) throw new Invalid("INVALID_DATA");
            return new KafkaEventEnvelope(id, owner, text(root,"tipo"), text(root,"agregadoTipo"),
                    uuid(text(root,"agregadoId")), occurred.toInstant(), uuid(text(root,"correlacionId")), data);
        } catch (IOException | IllegalArgumentException | DateTimeException exception) { throw new Invalid("INVALID_RECORD"); }
    }

    static String sha256(byte[] value) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value == null ? new byte[]{0} : value)); }
        catch (NoSuchAlgorithmException exception) { throw new IllegalStateException(exception); }
    }
}
