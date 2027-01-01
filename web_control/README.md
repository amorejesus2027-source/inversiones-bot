# Panel web de control

Este directorio es un servicio separado del proceso de trading. Se inicia con:

```sh
CONTROL_API_TOKEN="un-secreto-largo" python web_control/server.py
```

La API escucha en el puerto indicado por `PORT` (8080 por defecto). Los endpoints `/api/status` y `/api/config` requieren `Authorization: Bearer <CONTROL_API_TOKEN>`.

## Estado actual y límites

- La página es adaptable a móvil y sirve desde `/`.
- La API confirma que el servicio web está activo.
- El Worker aparece deliberadamente como no conectado.
- Los endpoints de configuración son de solo lectura y los POST responden 503.
- No se reciben ni se guardan credenciales de IQ Option.
- No se debe habilitar el control hasta añadir un canal autenticado y persistente entre el panel y el Worker, junto con una pausa global implementada y probada dentro del Worker.

## Siguiente integración

1. Añadir al Worker un heartbeat autenticado y un identificador de instancia.
2. Definir un canal de comandos autenticado con expiración, validación de esquema y auditoría.
3. Implementar pausa global persistente y estados inequívocos de detenido/activo.
4. Probar en entorno de práctica, sin ejecutar órdenes reales, antes de habilitar controles.
5. Configurar el servicio web como servicio separado en Railway. No cambiar el Procfile del Worker desde este directorio.
