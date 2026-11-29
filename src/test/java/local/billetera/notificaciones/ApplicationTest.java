package local.billetera.notificaciones;

import java.sql.DriverManager;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.builder.SpringApplicationBuilder;
import local.billetera.notificaciones.v1.ListNotificationsRequest;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="TEST_POSTGRES_URL",matches=".+")
class ApplicationTest {
    @Test void startupMigrationAndExplicitFixtureLoader() throws Exception {
        String url = System.getenv("TEST_POSTGRES_URL");
        String user = System.getenv("TEST_POSTGRES_USER"); String password = System.getenv("TEST_POSTGRES_PASSWORD");
        String schema = "app_" + UUID.randomUUID().toString().replace("-","");
        try (var connection = DriverManager.getConnection(url,user,password); var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
        }
        try {
            for (int run = 0; run < 2; run++) {
                try (var application = new SpringApplicationBuilder(NotificacionesApplication.class).run(
                        "--spring.datasource.url=" + url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema,
                        "--spring.datasource.username=" + user,"--spring.datasource.password=" + password,
                        "--billetera.grpc-enabled=false","--billetera.kafka.enabled=false","--examples.file=contracts/events/examples/presupuesto-observado.json",
                        "--examples.now=2026-11-28T15:01:00Z")) {
                    var store = application.getBean(NotificationStore.class);
                    UUID owner = UUID.fromString("11111111-1111-4111-8111-111111111111");
                    assertEquals(1,store.unread(owner).getCount());
                    assertEquals(1,store.list(owner,ListNotificationsRequest.getDefaultInstance()).getItemsCount());
                    assertFalse(application.containsBean("grpcServer"));
                    assertFalse(application.containsBean("kafkaUsersConsumer"));
                }
            }
        } finally {
            try (var connection = DriverManager.getConnection(url,user,password); var statement = connection.createStatement()) {
                statement.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }
}
