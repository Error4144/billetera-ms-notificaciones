package local.billetera.notificaciones;

import com.google.protobuf.Empty;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.UUID;
import java.util.concurrent.Executors;
import local.billetera.notificaciones.v1.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="TEST_POSTGRES_URL",matches=".+")
class NotificationStoreTest {
    private static final Instant NOW = Instant.parse("2026-11-28T15:01:00Z");
    private static final UUID USER = UUID.fromString("11111111-1111-4111-8111-111111111111");
    private static String schema;
    private static NotificationStore store;
    private static String url;
    private static final String PASSWORD = System.getenv("TEST_POSTGRES_PASSWORD");
    private static final String LOGIN = System.getenv("TEST_POSTGRES_USER");

    @BeforeAll static void prepare() throws Exception {
        url = System.getenv("TEST_POSTGRES_URL"); schema = "test_" + UUID.randomUUID().toString().replace("-","");
        try (var connection = DriverManager.getConnection(url,LOGIN,PASSWORD); var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
        }
        var source = new DriverManagerDataSource(url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema,LOGIN,PASSWORD);
        var flyway = Flyway.configure().dataSource(source).defaultSchema(schema).load(); flyway.migrate(); flyway.validate();
        store = new NotificationStore(new JdbcTemplate(source),new TransactionTemplate(new DataSourceTransactionManager(source)),Clock.fixed(NOW,ZoneOffset.UTC));
    }
    @AfterAll static void cleanup() throws Exception {
        if (schema != null) try (var connection = DriverManager.getConnection(url,LOGIN,PASSWORD); var statement = connection.createStatement()) {
            // schema is a locally generated constant prefix + UUID, never a caller-controlled identifier.
            statement.execute("DROP SCHEMA " + schema + " CASCADE");
        }
    }
    @Test void fixturesReadIsolationPaginationAndDeduplication() throws Exception {
        var budget = ExampleLoader.parse(Path.of("contracts/events/examples/presupuesto-observado.json"));
        var commitment = ExampleLoader.parse(Path.of("contracts/events/examples/compromiso-observado.json"));
        assertEquals(1,store.evaluateAndSave(budget,NOW,2));
        assertEquals(0,store.evaluateAndSave(budget,NOW,2));
        assertEquals(1,store.evaluateAndSave(commitment,NOW,2));
        assertEquals(2,store.unread(USER).getCount());
        var page = store.list(USER,ListNotificationsRequest.newBuilder().setPageSize(1).build());
        assertEquals(1,page.getItemsCount()); assertFalse(page.getNextCursor().isEmpty());
        var page2 = store.list(USER,ListNotificationsRequest.newBuilder().setPageSize(1).setCursor(page.getNextCursor()).build());
        assertEquals(1,page2.getItemsCount()); assertEquals("",page2.getNextCursor());
        assertNotEquals(page.getItems(0).getId(),page2.getItems(0).getId());
        var other = UUID.randomUUID();
        assertEquals(0,store.unread(other).getCount()); assertEquals(0,store.list(other,ListNotificationsRequest.getDefaultInstance()).getItemsCount());
        assertEquals(NotificationFailure.Code.NOT_FOUND,assertThrows(NotificationFailure.class,() -> store.markRead(other,page.getItems(0).getId())).code());
        assertEquals(NotificationFailure.Code.NOT_FOUND,assertThrows(NotificationFailure.class,() -> store.markRead(other,UUID.randomUUID().toString())).code());
        assertThrows(NotificationFailure.class,() -> store.list(other,ListNotificationsRequest.newBuilder().setCursor(page.getNextCursor()).build()));
        assertThrows(NotificationFailure.class,() -> store.list(USER,ListNotificationsRequest.newBuilder().setUnreadOnly(true).setCursor(page.getNextCursor()).build()));
        assertThrows(NotificationFailure.class,() -> store.list(USER,ListNotificationsRequest.newBuilder().setPageSize(101).build()));
        var read = store.markRead(USER,page.getItems(0).getId());
        assertTrue(read.hasReadAt()); assertEquals(read.getReadAt(),store.markRead(USER,read.getId()).getReadAt());
        assertEquals(1,store.unread(USER).getCount());
        assertEquals(1,store.list(USER,ListNotificationsRequest.newBuilder().setUnreadOnly(true).build()).getItemsCount());
    }
    @Test void rulesDefaultsNoopConflictsValidationAndConcurrency() throws Exception {
        UUID user = UUID.randomUUID();
        assertEquals(3,store.rules(user).getItemsCount());
        assertEquals(0,store.rules(user).getItems(0).getVersion());
        assertFalse(store.rules(user).getItems(0).hasUpdatedAt());
        var initial = UpdateNotificationRuleRequest.newBuilder().setType(NotificationType.PRESUPUESTO_UMBRAL)
                .setEnabled(true).setBudget(BudgetRuleParameters.newBuilder().setWarningPercentage(80)).build();
        var first = store.updateRule(user,initial); assertEquals(1,first.getVersion());
        assertEquals(first,store.updateRule(user,initial.toBuilder().setExpectedVersion(1).build()));
        assertEquals(NotificationFailure.Code.CONFLICT,assertThrows(NotificationFailure.class,() -> store.updateRule(user,initial)).code());
        assertEquals(2,store.updateRule(user,initial.toBuilder().setEnabled(false).setExpectedVersion(1).build()).getVersion());
        assertThrows(NotificationFailure.class,() -> store.updateRule(user,initial.toBuilder().setBudget(BudgetRuleParameters.newBuilder().setWarningPercentage(0)).build()));
        assertThrows(NotificationFailure.class,() -> store.updateRule(user,initial.toBuilder().setUpcoming(UpcomingRuleParameters.newBuilder().setDaysAhead(3)).build()));
        assertThrows(NotificationFailure.class,() -> store.updateRule(user,initial.toBuilder().setExpectedVersion(-1).build()));
        UUID concurrentUser = UUID.randomUUID();
        var executor = Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Callable<String> write = () -> {
                try { store.updateRule(concurrentUser,initial); return "created"; }
                catch (NotificationFailure exception) { return exception.code().name(); }
            };
            var results = executor.invokeAll(java.util.List.of(write,write));
            var outcomes = new HashSet<String>(); for (var result : results) outcomes.add(result.get());
            assertEquals(java.util.Set.of("created","CONFLICT"),outcomes);
        } finally { executor.shutdownNow(); }
    }
    @Test @EnabledIfEnvironmentVariable(named="TEST_CERTS",matches=".+")
    void grpcMutualTlsDelegationAndOperations() throws Exception {
        Path certificates = Path.of(System.getenv("TEST_CERTS"));
        var ssl = io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forServer(
                certificates.resolve("server.crt").toFile(),certificates.resolve("server.key").toFile())
                .trustManager(certificates.resolve("ca.crt").toFile())
                .clientAuth(io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth.REQUIRE).build();
        var server = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forPort(0).sslContext(ssl)
                .addService(io.grpc.ServerInterceptors.intercept(new local.billetera.notificaciones.rpc.NotificationsRpc(store),
                        new local.billetera.notificaciones.rpc.IdentityInterceptor())).build().start();
        var clientTls = io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forClient()
                .trustManager(certificates.resolve("ca.crt").toFile())
                .keyManager(certificates.resolve("bff.crt").toFile(),certificates.resolve("bff.key").toFile()).build();
        var channel = io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress("localhost",server.getPort()).sslContext(clientTls).build();
        try {
            var bare = NotificationsServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5,java.util.concurrent.TimeUnit.SECONDS);
            var noMetadata = assertThrows(io.grpc.StatusRuntimeException.class,() -> bare.getUnreadCount(Empty.getDefaultInstance()));
            assertEquals(io.grpc.Status.Code.PERMISSION_DENIED,noMetadata.getStatus().getCode(),noMetadata::toString);
            UUID user = UUID.randomUUID();
            var metadata = new io.grpc.Metadata();
            metadata.put(io.grpc.Metadata.Key.of("x-user-id",io.grpc.Metadata.ASCII_STRING_MARSHALLER),user.toString());
            metadata.put(io.grpc.Metadata.Key.of("x-correlation-id",io.grpc.Metadata.ASCII_STRING_MARSHALLER),UUID.randomUUID().toString());
            var stub = bare.withInterceptors(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(metadata));
            assertEquals(3,stub.listNotificationRules(Empty.getDefaultInstance()).getItemsCount());
            assertEquals(0,stub.getUnreadCount(Empty.getDefaultInstance()).getCount());
            assertEquals(0,stub.listNotifications(ListNotificationsRequest.getDefaultInstance()).getItemsCount());
            var request = UpdateNotificationRuleRequest.newBuilder().setType(NotificationType.PAGO_VENCIDO)
                    .setEnabled(false).setOverdue(Empty.getDefaultInstance()).build();
            assertEquals(1,stub.updateNotificationRule(request).getVersion());
            assertEquals(io.grpc.Status.Code.ABORTED,assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> stub.updateNotificationRule(request)).getStatus().getCode());
            assertEquals(io.grpc.Status.Code.NOT_FOUND,assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> stub.markNotificationRead(MarkNotificationReadRequest.newBuilder().setNotificationId(UUID.randomUUID().toString()).build())).getStatus().getCode());
            assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT,assertThrows(io.grpc.StatusRuntimeException.class,
                    () -> stub.listNotifications(ListNotificationsRequest.newBuilder().setPageSize(-1).build())).getStatus().getCode());
            var wrongTls = io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts.forClient().trustManager(certificates.resolve("ca.crt").toFile())
                    .keyManager(certificates.resolve("other.crt").toFile(),certificates.resolve("other.key").toFile()).build();
            var otherChannel = io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress("localhost",server.getPort()).sslContext(wrongTls).build();
            try {
                var otherStub = NotificationsServiceGrpc.newBlockingStub(otherChannel).withDeadlineAfter(5,java.util.concurrent.TimeUnit.SECONDS)
                        .withInterceptors(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(metadata));
                assertEquals(io.grpc.Status.Code.PERMISSION_DENIED,assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> otherStub.getUnreadCount(Empty.getDefaultInstance())).getStatus().getCode());
            } finally { otherChannel.shutdownNow().awaitTermination(5,java.util.concurrent.TimeUnit.SECONDS); }
        } finally {
            channel.shutdownNow().awaitTermination(5,java.util.concurrent.TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5,java.util.concurrent.TimeUnit.SECONDS);
        }
    }
}
