package local.billetera.notificaciones;

import com.google.protobuf.Timestamp;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;
import local.billetera.notificaciones.domain.AlertEvaluator;
import local.billetera.notificaciones.v1.*;

@Repository
@org.springframework.context.annotation.DependsOn("migrations")
public class NotificationStore {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final Clock clock;
    public NotificationStore(JdbcTemplate jdbc, TransactionTemplate tx, Clock clock) {
        this.jdbc = jdbc; this.tx = tx; this.clock = clock;
        this.jdbc.setQueryTimeout(5);
    }
    public static UUID uuid(String value) {
        try {
            UUID id = UUID.fromString(value);
            if (!id.toString().equalsIgnoreCase(value)) throw new IllegalArgumentException();
            return id;
        } catch (IllegalArgumentException | NullPointerException exception) {
            throw new NotificationFailure(NotificationFailure.Code.INVALID);
        }
    }
    public static Timestamp timestamp(Instant value) {
        return Timestamp.newBuilder().setSeconds(value.getEpochSecond()).setNanos(value.getNano()).build();
    }
    private static Instant instant(ResultSet row, String field) throws SQLException {
        return row.getTimestamp(field).toInstant();
    }
    private static Notification notification(ResultSet row, int index) throws SQLException {
        var result = Notification.newBuilder().setId(row.getString("id"))
                .setType(NotificationType.valueOf(row.getString("tipo")))
                .setCreatedAt(timestamp(instant(row,"creada_en")));
        if (row.getTimestamp("leida_en") != null) result.setReadAt(timestamp(instant(row,"leida_en")));
        if (result.getType() == NotificationType.PRESUPUESTO_UMBRAL) {
            result.setBudget(BudgetReference.newBuilder().setBudgetId(row.getString("recurso_id"))
                    .setPeriod(row.getString("periodo")).setWarningPercentage(row.getInt("umbral")));
        } else {
            result.setCommitment(CommitmentReference.newBuilder().setCommitmentId(row.getString("recurso_id"))
                    .setDueDate(row.getString("vencimiento"))
                    .setCommitmentType(CommitmentType.valueOf(row.getString("tipo_compromiso"))));
        }
        return result.build();
    }
    public ListNotificationsResponse list(UUID user, ListNotificationsRequest request) {
        int size = request.getPageSize() == 0 ? 20 : request.getPageSize();
        if (size < 1 || size > 100) throw new NotificationFailure(NotificationFailure.Code.INVALID);
        List<Object> args = new ArrayList<>(); args.add(user);
        String sql = "SELECT * FROM notificaciones WHERE usuario_id=?";
        if (request.getUnreadOnly()) sql += " AND leida_en IS NULL";
        if (!request.getCursor().isEmpty()) {
            try {
                if (request.getCursor().length() > 512) throw new IllegalArgumentException();
                String[] fields = new String(Base64.getUrlDecoder().decode(request.getCursor()), StandardCharsets.UTF_8).split("\\|",-1);
                if (fields.length != 5 || !fields[0].equals("1") || !fields[1].equals(user.toString())
                        || !fields[2].equals(Boolean.toString(request.getUnreadOnly()))) throw new IllegalArgumentException();
                Instant before = Instant.parse(fields[3]);
                if (before.isBefore(Instant.parse("0001-01-01T00:00:00Z"))
                        || before.isAfter(Instant.parse("9999-12-31T23:59:59.999999999Z"))) throw new IllegalArgumentException();
                sql += " AND (creada_en,id) < (?,?)";
                args.add(java.sql.Timestamp.from(before)); args.add(uuid(fields[4]));
            } catch (RuntimeException exception) { throw new NotificationFailure(NotificationFailure.Code.INVALID); }
        }
        args.add(size + 1);
        var items = jdbc.query(sql + " ORDER BY creada_en DESC,id DESC LIMIT ?", NotificationStore::notification, args.toArray());
        var result = ListNotificationsResponse.newBuilder();
        result.addAllItems(items.subList(0, Math.min(size,items.size())));
        if (items.size() > size) {
            Notification last = items.get(size-1);
            String cursor = "1|" + user + "|" + request.getUnreadOnly() + "|"
                    + Instant.ofEpochSecond(last.getCreatedAt().getSeconds(),last.getCreatedAt().getNanos()) + "|" + last.getId();
            result.setNextCursor(Base64.getUrlEncoder().withoutPadding().encodeToString(cursor.getBytes(StandardCharsets.UTF_8)));
        }
        return result.build();
    }
    public UnreadCount unread(UUID user) {
        Long count = jdbc.queryForObject("SELECT count(*) FROM notificaciones WHERE usuario_id=? AND leida_en IS NULL",Long.class,user);
        return UnreadCount.newBuilder().setCount(count == null ? 0 : count).build();
    }
    public Notification markRead(UUID user, String id) {
        var rows = jdbc.query("UPDATE notificaciones SET leida_en=COALESCE(leida_en,?) WHERE usuario_id=? AND id=? RETURNING *",
                NotificationStore::notification,java.sql.Timestamp.from(clock.instant()),user,uuid(id));
        if (rows.isEmpty()) throw new NotificationFailure(NotificationFailure.Code.NOT_FOUND);
        return rows.get(0);
    }
    private static void validType(NotificationType type) {
        if (type == NotificationType.NOTIFICATION_TYPE_UNSPECIFIED || type == NotificationType.UNRECOGNIZED)
            throw new NotificationFailure(NotificationFailure.Code.INVALID);
    }
    private static NotificationRule rule(NotificationType type, boolean enabled, int parameter, long version, Instant updated) {
        var result = NotificationRule.newBuilder().setType(type).setEnabled(enabled).setVersion(version);
        if (updated != null) result.setUpdatedAt(timestamp(updated));
        switch (type) {
            case PRESUPUESTO_UMBRAL -> result.setBudget(BudgetRuleParameters.newBuilder().setWarningPercentage(parameter));
            case VENCIMIENTO_PROXIMO -> result.setUpcoming(UpcomingRuleParameters.newBuilder().setDaysAhead(parameter));
            case PAGO_VENCIDO -> result.setOverdue(com.google.protobuf.Empty.getDefaultInstance());
            default -> throw new NotificationFailure(NotificationFailure.Code.INVALID);
        }
        return result.build();
    }
    public NotificationRule getRule(UUID user, NotificationType type) {
        validType(type);
        var rows = jdbc.query("SELECT * FROM reglas_alerta WHERE usuario_id=? AND tipo=?", (row,index) -> rule(type,
                row.getBoolean("activa"),row.getInt("parametro"),row.getLong("version"),instant(row,"actualizada_en")),user,type.name());
        return rows.isEmpty() ? rule(type,true,type == NotificationType.PRESUPUESTO_UMBRAL ? 80 : 3,0,null) : rows.get(0);
    }
    public NotificationRules rules(UUID user) {
        return NotificationRules.newBuilder().addItems(getRule(user,NotificationType.PRESUPUESTO_UMBRAL))
                .addItems(getRule(user,NotificationType.VENCIMIENTO_PROXIMO)).addItems(getRule(user,NotificationType.PAGO_VENCIDO)).build();
    }
    void lock(UUID user) {
        // Serialize rule changes and evaluation for one owner, including first creation races.
        jdbc.execute((org.springframework.jdbc.core.ConnectionCallback<Void>) connection -> {
            try (var statement = connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?,0))")) {
                statement.setQueryTimeout(5);
                statement.setString(1,user.toString()); statement.execute();
            }
            return null;
        });
    }
    public NotificationRule updateRule(UUID user, UpdateNotificationRuleRequest request) {
        NotificationType type = request.getType(); validType(type);
        int parameter;
        switch (type) {
            case PRESUPUESTO_UMBRAL -> {
                parameter = request.getBudget().getWarningPercentage();
                if (!request.hasBudget() || parameter < 1 || parameter > 100) throw new NotificationFailure(NotificationFailure.Code.INVALID);
            }
            case VENCIMIENTO_PROXIMO -> {
                parameter = request.getUpcoming().getDaysAhead();
                if (!request.hasUpcoming() || parameter < 0 || parameter > 30) throw new NotificationFailure(NotificationFailure.Code.INVALID);
            }
            case PAGO_VENCIDO -> {
                parameter = 0;
                if (!request.hasOverdue()) throw new NotificationFailure(NotificationFailure.Code.INVALID);
            }
            default -> throw new NotificationFailure(NotificationFailure.Code.INVALID);
        }
        if (request.getExpectedVersion() < 0) throw new NotificationFailure(NotificationFailure.Code.INVALID);
        return tx.execute(transaction -> {
            lock(user);
            NotificationRule previous = getRule(user,type);
            if (previous.getVersion() != request.getExpectedVersion()) throw new NotificationFailure(NotificationFailure.Code.CONFLICT);
            boolean same = previous.getEnabled() == request.getEnabled()
                    && (type == NotificationType.PAGO_VENCIDO || (type == NotificationType.PRESUPUESTO_UMBRAL
                    ? previous.getBudget().getWarningPercentage() : previous.getUpcoming().getDaysAhead()) == parameter);
            if (previous.getVersion() > 0 && same) return previous;
            if (previous.getVersion() == Long.MAX_VALUE) throw new NotificationFailure(NotificationFailure.Code.CONFLICT);
            jdbc.update("INSERT INTO reglas_alerta(usuario_id,tipo,activa,parametro,version,actualizada_en) VALUES (?,?,?,?,?,?) "
                    + "ON CONFLICT(usuario_id,tipo) DO UPDATE SET activa=EXCLUDED.activa,parametro=EXCLUDED.parametro,version=EXCLUDED.version,actualizada_en=EXCLUDED.actualizada_en",
                    user,type.name(),request.getEnabled(),type == NotificationType.PAGO_VENCIDO ? null : parameter,
                    previous.getVersion()+1,java.sql.Timestamp.from(clock.instant()));
            return getRule(user,type);
        });
    }
    /** Called by future transactional consumer or the explicit example loader, never a public RPC. */
    public long observedPreferencesVersion(UUID user) {
        var versions = jdbc.query("SELECT version_minima FROM preferencias_observadas WHERE usuario_id=?",(row,index) -> row.getLong(1),user);
        return versions.isEmpty() ? 0 : versions.get(0);
    }
    public int evaluateAndSave(AlertEvaluator.Observation observation, Instant now, long knownPreferencesVersion) {
        if (knownPreferencesVersion < 0) throw new NotificationFailure(NotificationFailure.Code.INVALID);
        return tx.execute(transaction -> {
            UUID user = observation.context().userId(); lock(user);
            long requiredVersion = Math.max(knownPreferencesVersion,observedPreferencesVersion(user));
            NotificationRules values = rules(user);
            var budget = values.getItems(0); var upcoming = values.getItems(1); var overdue = values.getItems(2);
            var configuration = new AlertEvaluator.Rules(budget.getEnabled(),budget.getBudget().getWarningPercentage(),
                    upcoming.getEnabled(),upcoming.getUpcoming().getDaysAhead(),overdue.getEnabled());
            int inserted = 0;
            for (var candidate : AlertEvaluator.evaluate(observation,configuration,now,requiredVersion)) {
                inserted += save(candidate, now);
            }
            return inserted;
        });
    }

    /** The Kafka processor holds the owner's lock and records the event in the same transaction. */
    boolean saveBudgetAlert(UUID user, UUID budget, YearMonth period, BigInteger limit, BigInteger spent, Instant now) {
        var rule = getRule(user, NotificationType.PRESUPUESTO_UMBRAL);
        return rule.getEnabled() && AlertEvaluator.budgetAlert(user, budget, period, limit, spent,
                rule.getBudget().getWarningPercentage()).map(candidate -> save(candidate, now) > 0).orElse(false);
    }

    private int save(AlertEvaluator.Candidate candidate, Instant now) {
        String period = null; Integer threshold = null; LocalDate due = null; String commitmentType = null;
        if (candidate.reference() instanceof AlertEvaluator.BudgetReference reference) {
            period = reference.period().toString(); threshold = reference.warningPercentage();
        } else if (candidate.reference() instanceof AlertEvaluator.CommitmentReference reference) {
            due = reference.dueDate(); commitmentType = reference.type().name();
        }
        return jdbc.update("INSERT INTO notificaciones(id,usuario_id,recurso_id,tipo,clave_semantica,periodo,umbral,vencimiento,tipo_compromiso,creada_en) "
                + "VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(usuario_id,clave_semantica) DO NOTHING",UUID.randomUUID(),candidate.userId(),
                candidate.resourceId(),candidate.type().name(),candidate.semanticKey(),period,threshold,due,commitmentType,java.sql.Timestamp.from(now));
    }
}
