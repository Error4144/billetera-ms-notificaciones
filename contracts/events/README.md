# Observación de alertas: propuesta para Transacciones

El [esquema](observacion-alerta.v1.schema.json) y los ejemplos de
[presupuesto](examples/presupuesto-observado.json) y
[compromiso](examples/compromiso-observado.json) son borradores. Transacciones
todavía no emite este tipo. No deben confundirse con eventos instalados.

Se propone ObservacionAlertaActualizada en billetera.finanzas.eventos.v1, con
usuarioId como clave de partición y el mismo sobre base de eventos de Usuarios.
Los datos permiten evaluar reglas propias de Notificaciones, no ordenan crear un aviso.

Revisar revisiones monotónicas, invalidaciones, versión de preferencias, zona,
reconciliación periódica y frescura con el productor antes de congelarlo. El
intervalo de cinco minutos de los ejemplos es ilustrativo, no un acuerdo de TTL.
La fecha y la zona deben ser coherentes; el consumidor no usa la fecha de un ejemplo
como reloj actual. Las condiciones y límites están en
[CONTRATO_MINIMO](../../docs/CONTRATO_MINIMO.md).

JSON Schema comprueba estructura y formatos. Comparar IDs/versiones, validar zona
IANA, ordenar instantes y verificar rangos monetarios requieren controles semánticos.
El consumo presupuestario es texto decimal de rango ampliado y se calcula con
enteros exactos. No se deben convertir esos valores a double en Java ni Number
en TypeScript para evaluar porcentajes.
