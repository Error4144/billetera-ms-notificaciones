package local.billetera.notificaciones.rpc;

import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.context.SmartLifecycle;
import local.billetera.notificaciones.NotificationStore;

@Component
@ConditionalOnProperty(name="billetera.grpc-enabled",havingValue="true",matchIfMissing=true)
public final class GrpcServer implements SmartLifecycle {
    private final NotificationStore store;
    private final Environment environment;
    private Server server;
    public GrpcServer(NotificationStore store, Environment environment) { this.store = store; this.environment = environment; }
    private File file(String variable) { return new File(environment.getRequiredProperty(variable)); }
    @Override public synchronized void start() {
        try {
            var tls = GrpcSslContexts.forServer(file("GRPC_TLS_CERT_FILE"),file("GRPC_TLS_KEY_FILE"))
                    .trustManager(file("GRPC_TLS_CA_FILE")).clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forPort(environment.getProperty("billetera.grpc-port",Integer.class,50053))
                    .sslContext(tls).maxInboundMessageSize(65536).maxConnectionAge(30,TimeUnit.MINUTES)
                    .addService(ServerInterceptors.intercept(new NotificationsRpc(store),new IdentityInterceptor())).build().start();
        } catch (IOException exception) { throw new IllegalStateException("Cannot start notifications gRPC",exception); }
    }
    @Override public synchronized void stop() {
        if (server == null) return;
        server.shutdown();
        try { if (!server.awaitTermination(5,TimeUnit.SECONDS)) server.shutdownNow(); }
        catch (InterruptedException exception) { server.shutdownNow(); Thread.currentThread().interrupt(); }
    }
    @Override public boolean isRunning() { return server != null && !server.isShutdown(); }
    public void awaitTermination() throws InterruptedException { server.awaitTermination(); }
}
