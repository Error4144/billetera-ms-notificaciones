package local.billetera.notificaciones.rpc;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.UUID;
import java.util.function.Supplier;
import local.billetera.notificaciones.NotificationFailure;
import local.billetera.notificaciones.NotificationStore;
import local.billetera.notificaciones.v1.*;

public final class NotificationsRpc extends NotificationsServiceGrpc.NotificationsServiceImplBase {
    private final NotificationStore store;
    public NotificationsRpc(NotificationStore store) { this.store = store; }
    private static UUID owner() {
        UUID user = IdentityInterceptor.OWNER.get();
        if (user == null) throw Status.UNAUTHENTICATED.asRuntimeException();
        return user;
    }
    private static <T> void respond(StreamObserver<T> observer, Supplier<T> operation) {
        try { T result = operation.get(); observer.onNext(result); observer.onCompleted(); }
        catch (NotificationFailure exception) {
            Status status = switch (exception.code()) {
                case INVALID -> Status.INVALID_ARGUMENT;
                case NOT_FOUND -> Status.NOT_FOUND;
                case CONFLICT -> Status.ABORTED;
            };
            observer.onError(status.withDescription(exception.code().name()).asRuntimeException());
        } catch (io.grpc.StatusRuntimeException exception) { observer.onError(exception); }
        catch (org.springframework.dao.TransientDataAccessException | org.springframework.dao.DataAccessResourceFailureException exception) {
            observer.onError(Status.UNAVAILABLE.withDescription("Storage temporarily unavailable").asRuntimeException());
        } catch (RuntimeException exception) {
            observer.onError(Status.INTERNAL.withDescription("Notification operation failed").asRuntimeException());
        }
    }
    @Override public void listNotifications(ListNotificationsRequest request, StreamObserver<ListNotificationsResponse> observer) {
        respond(observer,() -> store.list(owner(),request));
    }
    @Override public void getUnreadCount(Empty request, StreamObserver<UnreadCount> observer) {
        respond(observer,() -> store.unread(owner()));
    }
    @Override public void markNotificationRead(MarkNotificationReadRequest request, StreamObserver<Notification> observer) {
        respond(observer,() -> store.markRead(owner(),request.getNotificationId()));
    }
    @Override public void listNotificationRules(Empty request, StreamObserver<NotificationRules> observer) {
        respond(observer,() -> store.rules(owner()));
    }
    @Override public void updateNotificationRule(UpdateNotificationRuleRequest request, StreamObserver<NotificationRule> observer) {
        respond(observer,() -> store.updateRule(owner(),request));
    }
}
