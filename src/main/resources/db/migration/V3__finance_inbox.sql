ALTER TABLE eventos_procesados DROP CONSTRAINT eventos_procesados_tipo_check;
ALTER TABLE eventos_procesados ADD CONSTRAINT eventos_procesados_tipo_check
 CHECK (tipo IN ('UsuarioRegistrado','PreferenciasActualizadas','PresupuestoAlertaAlcanzada'));
