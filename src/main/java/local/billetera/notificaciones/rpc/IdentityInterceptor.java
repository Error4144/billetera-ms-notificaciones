package local.billetera.notificaciones.rpc;

import io.grpc.*;
import java.security.cert.X509Certificate;
import java.util.UUID;
import javax.net.ssl.SSLSession;
import local.billetera.notificaciones.NotificationStore;

/** Only a CA-authenticated BFF with the exact URI SAN may delegate an owner. */
public final class IdentityInterceptor implements ServerInterceptor {
    public static final Context.Key<UUID> OWNER = Context.key("notification-owner");
    private static final Metadata.Key<String> USER = Metadata.Key.of("x-user-id",Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> CORRELATION = Metadata.Key.of("x-correlation-id",Metadata.ASCII_STRING_MARSHALLER);
    @Override public <ReqT,RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT,RespT> call, Metadata headers, ServerCallHandler<ReqT,RespT> next) {
        SSLSession session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
        if (session == null) return reject(call,Status.UNAUTHENTICATED);
        try {
            var certificate = (X509Certificate)session.getPeerCertificates()[0];
            var names = certificate.getSubjectAlternativeNames();
            boolean allowed = names != null && names.stream().anyMatch(name -> Integer.valueOf(6).equals(name.get(0))
                    && "spiffe://billetera/bff-graphql".equals(name.get(1)));
            if (!allowed) return reject(call,Status.PERMISSION_DENIED);
        } catch (java.security.cert.CertificateParsingException | javax.net.ssl.SSLPeerUnverifiedException exception) {
            return reject(call,Status.UNAUTHENTICATED);
        }
        try {
            UUID owner = NotificationStore.uuid(headers.get(USER));
            NotificationStore.uuid(headers.get(CORRELATION));
            return Contexts.interceptCall(Context.current().withValue(OWNER,owner),call,headers,next);
        } catch (local.billetera.notificaciones.NotificationFailure exception) {
            return reject(call,Status.PERMISSION_DENIED);
        }
    }
    private static <ReqT,RespT> ServerCall.Listener<ReqT> reject(ServerCall<ReqT,RespT> call, Status status) {
        call.close(status.withDescription("Unauthorized service context"),new Metadata());
        return new ServerCall.Listener<>() { };
    }
}
