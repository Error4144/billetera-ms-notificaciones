package local.billetera.notificaciones;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.ZoneId;
import local.billetera.notificaciones.domain.AlertEvaluator;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** Explicit local CLI fixture import. Not a Kafka consumer or an RPC endpoint. */
@Component
@ConditionalOnProperty(name="examples.file")
public final class ExampleLoader implements ApplicationRunner {
    private final NotificationStore store;
    private final Environment environment;
    public ExampleLoader(NotificationStore store, Environment environment) { this.store = store; this.environment = environment; }
    static String text(JsonNode object, String key) {
        JsonNode value = object.required(key);
        if (!value.isTextual() || value.textValue().isEmpty()) throw new IllegalArgumentException("Missing text: " + key);
        return value.textValue();
    }
    static long version(JsonNode object, String key) {
        String value = text(object,key);
        if (!value.matches("[1-9][0-9]{0,18}")) throw new IllegalArgumentException("Invalid version");
        return Long.parseLong(value);
    }
    public static AlertEvaluator.Observation parse(Path file) throws IOException {
        JsonNode root = new ObjectMapper().readTree(file.toFile());
        if (!text(root,"tipo").equals("ObservacionAlertaActualizada") || !root.required("versionEsquema").isIntegralNumber()
                || root.required("versionEsquema").intValue() != 1) throw new IllegalArgumentException("Unsupported event");
        NotificationStore.uuid(text(root,"eventoId")); NotificationStore.uuid(text(root,"correlacionId"));
        Instant.parse(text(root,"ocurridoEn"));
        JsonNode data = root.required("datos");
        version(data,"versionObservacion");
        var context = new AlertEvaluator.Context(NotificationStore.uuid(text(root,"usuarioId")),NotificationStore.uuid(text(root,"agregadoId")),
                version(data,"versionPreferencias"),ZoneId.of(text(data,"zonaHoraria")),LocalDate.parse(text(data,"fechaLocal")),
                Instant.parse(text(data,"observadaEn")),Instant.parse(text(data,"validaHasta")));
        return switch (text(root,"agregadoTipo")) {
            case "Presupuesto" -> {
                if (!text(data,"moneda").equals("CLP") || !data.required("vigente").isBoolean()) throw new IllegalArgumentException("Invalid budget");
                String limit = text(data,"limite"); String spent = text(data,"consumo");
                if (!limit.matches("[1-9][0-9]{0,18}") || !spent.matches("0|[1-9][0-9]*")) throw new IllegalArgumentException("Invalid amount");
                yield new AlertEvaluator.Budget(context,YearMonth.parse(text(data,"periodo")),data.required("vigente").booleanValue(),
                        new BigInteger(limit),new BigInteger(spent));
            }
            case "CompromisoFinanciero" -> {
                version(data,"versionRecurso");
                yield new AlertEvaluator.Commitment(context,AlertEvaluator.CommitmentType.valueOf(text(data,"tipoCompromiso")),
                        AlertEvaluator.State.valueOf(text(data,"estado")),LocalDate.parse(text(data,"fechaVencimiento")));
            }
            default -> throw new IllegalArgumentException("Unsupported aggregate");
        };
    }
    @Override public void run(ApplicationArguments args) throws IOException {
        if (!args.containsOption("examples.file") || !args.containsOption("examples.now")) {
            throw new IllegalArgumentException("Fixture import requires explicit --examples.file and --examples.now CLI options");
        }
        var observation = parse(Path.of(environment.getRequiredProperty("examples.file")));
        Instant now = Instant.parse(environment.getRequiredProperty("examples.now"));
        int count = store.evaluateAndSave(observation,now,observation.context().preferencesVersion());
        System.out.println("EXAMPLES ONLY: inserted=" + count + ", owner=" + observation.context().userId());
    }
}
