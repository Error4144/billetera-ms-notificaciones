package local.billetera.notificaciones;

public final class NotificationFailure extends RuntimeException {
    private static final long serialVersionUID = 1L;
    public enum Code { INVALID, NOT_FOUND, CONFLICT }
    private final Code code;
    public NotificationFailure(Code code) { super(code.name()); this.code = code; }
    public Code code() { return code; }
}
