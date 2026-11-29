# Microservicio de Notificaciones

Java 17, Spring Boot, PostgreSQL propio y servidor gRPC con mTLS. Implementa las
tres reglas RN-11, bandeja paginada, conteo de no leídas, primera lectura idempotente
y edición de reglas con control de versiones. Las migraciones se aplican con Flyway.

La [guía de ejemplos y conexiones](docs/EJEMPLOS_Y_CONEXIONES.md) explica cómo
ejecutarlos y conectar después Transacciones. La
[entrega para integración](docs/ENTREGA_EQUIPO.md) contiene arranque, carga de JSON,
metadatos gRPC, tablas, pruebas y pendientes.

El [consumidor de Usuarios](docs/CONSUMO_USUARIOS.md) ya está conectado a Kafka:
inbox transaccional, defaults sin sobrescribir personalizaciones, mayor versión
de preferencias y aislamiento durable de mensajes inválidos.

La [propuesta de contrato mínimo](docs/CONTRATO_MINIMO.md) define la siguiente
entrega y distingue las reglas documentadas de las decisiones pendientes.
El [contrato Protobuf](proto/billetera/notificaciones/v1/notificaciones.proto) es
la fuente del servidor y la copia que deberá usar el BFF.

Alcance mínimo: reglas de presupuesto, vencimiento próximo y pago vencido; bandeja
propia, conteo de no leídas y primera lectura idempotente. La información financiera
llega por Kafka desde Transacciones. Notificaciones no consulta las bases de otros
servicios ni hace llamadas directas a Usuarios o Transacciones.

Incluye ejemplos JSON cargables explícitamente a una base local; no se cargan al
arrancar el servidor. Falta el contrato/productor y consumidor de observaciones
financieras. GraphQL/frontend ya consumen bandeja y reglas con sesión
validada en Usuarios. La observación y su
frescura siguen pendientes de coordinación con Transacciones.
