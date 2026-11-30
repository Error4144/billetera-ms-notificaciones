package local.billetera.notificaciones;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import javax.sql.DataSource;

@SpringBootApplication
@EnableConfigurationProperties(InfrastructureProperties.class)
public class NotificacionesApplication {
    public static void main(String[] args) {
        boolean examples = java.util.Arrays.stream(args).anyMatch(value -> value.startsWith("--examples.file="));
        if (examples) {
            if (java.util.Arrays.stream(args).anyMatch(value -> value.startsWith("--billetera.grpc-enabled=")
                    || value.startsWith("--billetera.kafka.enabled=") || value.startsWith("--billetera.kafka.finanzas-enabled="))) {
                throw new IllegalArgumentException("Examples cannot override transport enablement");
            }
            String[] options = java.util.Arrays.copyOf(args,args.length+3);
            options[args.length] = "--billetera.grpc-enabled=false";
            options[args.length+1] = "--billetera.kafka.enabled=false";
            options[args.length+2] = "--billetera.kafka.finanzas-enabled=false";
            try (var context = SpringApplication.run(NotificacionesApplication.class, options)) {
                context.getBean(ExampleLoader.class);
            }
        } else {
            try (var context = SpringApplication.run(NotificacionesApplication.class, args)) {
                context.getBean(local.billetera.notificaciones.rpc.GrpcServer.class).awaitTermination();
            } catch (InterruptedException exception) { Thread.currentThread().interrupt(); }
        }
    }
    @Bean Clock clock() { return Clock.systemUTC(); }
    @Bean(initMethod="migrate") org.flywaydb.core.Flyway migrations(DataSource source) {
        return org.flywaydb.core.Flyway.configure().dataSource(source).load();
    }
    @Bean TransactionTemplate transactions(DataSource source) {
        return new TransactionTemplate(new DataSourceTransactionManager(source));
    }
}
