BOT IQ OPTION M1 + IA SUPERVISADA (MODO SOMBRA)
================================================

ARCHIVOS DEL PAQUETE
- bot.py: conexión IQ Option PRACTICE, análisis M1, Telegram, PostgreSQL y ejecución.
- strategy.py: estrategia OHLC multiescala; analiza estructura de 20 y 50 velas cerradas, zonas de 60 velas y ruptura de rango de 20 velas. La IA no autoriza compras ni cambia las reglas.
- learning.py: registro/resolución de señales sombra (simulaciones separadas).
- evolution.py: motor evolutivo existente; sus propuestas no activan reglas sin aprobación.
- candle_memory.py: memoria cronológica de velas.
- ai_model.py: extracción de características y modelo supervisado con outcomes reales.
- requirements.txt y Procfile: despliegue Railway.
- tests/: pruebas locales del módulo IA.

CONFIGURACIÓN PROTEGIDA
Par: GBPUSD-OTC
Cuenta: PRACTICE (el código selecciona PRACTICE; nunca REAL)
Importe: 500 fijo
Expiración: 1 minuto
Máximo: 1 orden por minuto
Pausa por pérdidas consecutivas: desactivada
Límite diario de P&L: desactivado
Martingala/progresión: desactivada

VARIABLES EN RAILWAY
IQ_EMAIL                 correo de IQ Option
IQ_PASSWORD              contraseña de IQ Option
DATABASE_URL             PostgreSQL de Railway
TELEGRAM_TOKEN           token del bot Telegram
TELEGRAM_CHAT_ID         ID del grupo/chat
REDIS_URL                opcional; deduplicación entre reinicios
TRADING_ENABLED          true para operar en PRACTICE; false para observación

No cambies BASE_AMOUNT, EXPIRATION ni PARES_PREFERIDOS en el código para este perfil.
Comprueba que IQ Option esté realmente en PRACTICE antes de iniciar.

QUÉ APRENDE LA IA
1. Calcula variables solo con velas disponibles al cierre de la señal.
2. Guarda una instantánea de variables cuando IQ Option acepta la orden.
3. Espera el resultado liquidado y confirmado por el broker.
4. Etiqueta únicamente esa operación real en ai_trade_samples.
5. Entrena un modelo candidato y valida en el tramo temporal posterior.
6. Guarda el modelo como candidato NO ACTIVO. Su score es experimental, no probabilidad
   calibrada ni recomendación de entrada.

La IA NO usa resultados de learning_shadow para entrenar el modelo supervisado, no
mezcla simulaciones con operaciones reales y no cambia la estrategia ni autoriza compras. El módulo estadístico usa contexto de 21 velas y variables de varios horizontes.
No activa automáticamente un modelo. Se necesitan suficientes muestras etiquetadas.

INSTALACIÓN EN RAILWAY
1. Sube todos los archivos de este ZIP a la raíz del repositorio GitHub.
2. Verifica que los nombres sean exactos (bot.py, strategy.py, etc.).
3. Conecta PostgreSQL y configura las variables anteriores.
4. Deploy y revisa Deploy Logs.
5. Confirma el mensaje de conexión a PRACTICE y la inicialización de PostgreSQL/IA.
6. Verifica que trade_history se liquide y que ai_trade_samples reciba registros.

IMPORTANTE SOBRE DATOS ANTIGUOS
No se eliminan ni se reinterpretan filas antiguas. El modelo solo usa operaciones para
las que existe una instantánea ai_trade_samples y un outcome confirmado en trade_history.
Las operaciones previas a instalar este paquete no tienen características capturadas y
no se inventan ni reconstruyen con datos incompletos.

PRUEBAS LOCALES
python -m py_compile bot.py strategy.py learning.py evolution.py candle_memory.py ai_model.py
python -m unittest discover -s tests -v

RIESGO
No hay pausa automática por pérdidas consecutivas ni límite diario de P&L. El bot puede
seguir ejecutando señales válidas después de una o varias pérdidas. Se mantienen la
verificación de PostgreSQL, el máximo de una orden por minuto, el activo fijo, el importe
fijo y la cuenta PRACTICE. El modelo no garantiza ganancias; las opciones binarias pueden
ocasionar la pérdida total del importe arriesgado. Mantén PRACTICE mientras se reúnen y
validan datos suficientes.


ACTUALIZACIÓN DE AUDITORÍA Y APRENDIZAJE MULTIESCALA
- La liquidación PostgreSQL ahora procesa las órdenes aceptadas pendientes en orden cronológico ASC (las más antiguas primero). Esto evita que un lote limitado vuelva a consultar siempre las órdenes recientes y deje atrás las antiguas.
- El worker registra el tamaño de la cola pendiente y la fecha de la orden más antigua.
- El modelo sombra usa 50 velas cerradas y contexto de 10/20/50 velas, eficiencia, alineación de tendencia y distancias normalizadas a extremos recientes.
- El modelo candidato requiere al menos 50 operaciones reales liquidadas y validación temporal mínima; nunca autoriza operaciones.
- No se ajustaron umbrales de entrada con las muestras actuales: 22 operaciones reales liquidadas son insuficientes para inferir una regla robusta.
- No se modifican ni borran registros existentes de PostgreSQL.

ACTUALIZACIÓN DE LIQUIDACIÓN (v3.1)
- El worker rota los lotes pendientes por el ID interno de PostgreSQL para no quedarse
  consultando indefinidamente las mismas órdenes antiguas.
- Si IQ Option no devuelve un resultado verificable, la operación permanece pendiente.
- Se añadieron logs por intento, orden aún no vencida, ausencia de respuesta y resultado
  no interpretable.
- No requiere ALTER TABLE ni modifica retroactivamente el historial.
- El cursor de rotación vive en memoria del proceso; tras reiniciar comienza desde el
  principio, pero vuelve a avanzar en cada ciclo.

ACTUALIZACIÓN v3.2 - EVALUACIÓN AUTOMÁTICA Y COLA DE LIQUIDACIÓN
- EVOLUTION_ENABLED=true ejecuta evaluaciones periódicas automáticas con operaciones
  aceptadas y liquidadas. El informe desglosa resultados por par, estrategia y dirección.
- Los resultados de learning_shadow nunca se mezclan con P&L real.
- Las propuestas evolutivas quedan INACTIVAS para revisión; no cambian por sí solas
  las reglas de entrada, el importe, la expiración ni el límite de operaciones.
- El worker de liquidación reserva la mayor parte del lote para operaciones recientes
  ya vencidas y un cupo para recorrer operaciones antiguas. Así se evita que cientos
  de pendientes antiguos retrasen las órdenes nuevas.
- Una respuesta no verificable del bróker permanece pendiente; nunca se inventa win/loss.
- MAX_SETTLEMENTS_PER_PASS=4 por defecto. Ajustar solo después de observar BETINFO_BUSY,
  BETINFO_TIMEOUT y los límites de respuesta de IQ Option.
- El análisis OHLC ya registra distancias a soporte/resistencia y rechazo/ruptura en
  signal_features; se mantienen como variables de evaluación, sin imponer un filtro
  duro que suprima todas las señales cercanas a zonas.

VARIABLES ADICIONALES
EVOLUTION_ENABLED=true
EVOLUTION_INTERVAL=900
EVOLUTION_MIN_SAMPLES=40
MAX_SETTLEMENTS_PER_PASS=4
BETINFO_TIMEOUT_SECONDS=7
PENDING_BLOCK_SECONDS=300

NOTA DE SEGURIDAD
Esta versión no activa automáticamente candidatos de estrategia. La evaluación sí es
automática, pero una propuesta necesita revisión y validación en PRACTICE antes de ser
activada manualmente. No desplegar en REAL.

OPTIMIZACIÓN EXPERIMENTAL GBPUSD-OTC (v3.2.1)
- Se añadió una penalización SUAVE y gradual por poco recorrido disponible hasta
  resistencia para CALL y hasta soporte para PUT. No es un bloqueo duro.
- Se añadió una penalización pequeña cuando los contextos de 20 y 50 velas se
  oponen simultáneamente a la dirección de la señal.
- Se registran zone_room_penalty, countertrend_penalty, score_before_context_adjustment
  y available_room_ranges en signal_features para evaluar posteriormente resultados.
- No se usan los porcentajes históricos de fuerza como umbrales rígidos: las muestras
  por rango y estrategia siguen siendo pequeñas y requieren validación temporal.
- La evaluación automática sigue generando propuestas inactivas; no activa por sí sola
  nuevos parámetros ni cambia importe, expiración, cuenta o frecuencia de entradas.
- Mantener PRACTICE. Comparar tasa de acierto, P&L neto, número de señales y resultados
  por estrategia durante un período nuevo antes de aprobar cualquier propuesta.


ACTUALIZACIÓN v3.2.2 — CONEXIÓN IQ OPTION
- El arranque ya no termina el worker por un timeout/JSONDecodeError durante iq.connect().
- Se realizan reintentos con espera progresiva limitada a 60 segundos.
- El bot no continúa a inicialización de trading hasta confirmar conexión y seleccionar PRACTICE.
- No se modifican importe, expiración, par, estrategia ni esquema PostgreSQL.
- La corrección no garantiza disponibilidad del servicio IQ Option ni evita interrupciones externas.

ACTUALIZACIÓN v3.2.3 — HOTFIX DE COMPATIBILIDAD DE IMPORTACIÓN
- Se conserva el conjunto completo v3.2.2 y sus reintentos de conexión.
- Se declara explícitamente la API pública de evolution.py usada por bot.py.
- Se añade railway_preflight.py para comprobar que Railway está cargando el evolution.py correcto.
- Se añade una prueba de contrato de importación.
- Desplegar TODOS los archivos en la raíz del repositorio, en un mismo commit.
- No desplegar bot.py por separado ni mezclar archivos de versiones diferentes.


VERSIÓN 3.2.4: hotfix de liquidación. Consulta DEPLOY_RAILWAY.txt para los cambios y validaciones.


ACTUALIZACIÓN v3.2.5 — LIQUIDACIÓN POR ESTADO DEL BROKER Y RIESGO SUAVE DE REBOTE
- En get_betinfo, `win`/`loose`/`equal` ahora gobierna la clasificación terminal.
- Una respuesta `loose` se registra como pérdida del depósito; nunca se transforma
  en WIN por calcular payout menos depósito. `equal`/`draw` se registra como cero.
- Una respuesta parcial, desconocida o sin ID coincidente permanece pendiente; no se
  inventa resultado ni se entrena la IA con ella.
- La evaluación adaptativa añade una penalización gradual (no bloqueante) cuando
  la vela anterior fue contraria y relativamente amplia, además de la penalización
  existente por recorrido disponible hasta soporte/resistencia.
- No se añaden filtros duros ni se cambian importe, expiración, par o frecuencia.
- Los registros antiguos ya guardados no se corrigen automáticamente. Revisar
  CORREGIR_OPERACION_14576823497.sql y ejecutar su UPDATE solo tras confirmar
  que el ID corresponde a la operación de IQ Option.
- Mantener PRACTICE y revisar logs BETINFO/LIQUIDACION durante pruebas reales.
