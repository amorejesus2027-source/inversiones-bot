BOT IQ OPTION — EVOLUCIÓN EXPERIMENTAL PRACTICE
Fecha: 27-12-2026

ARCHIVOS DEL PAQUETE
- bot.py
- strategy.py
- learning.py
- evolution.py
- candle_memory.py
- ai_model.py
- requirements.txt
- test_strategy_guard.py (prueba local; no es necesario desplegarlo en Railway)

HALLAZGO QUE MOTIVÓ EL CAMBIO
En los registros de 10:07 y 10:09 (hora Colombia) se ejecutaron dos CALL perdedoras:
- 10:07: ID 14577863451, IMPULSO, score 66.4, RSI 75.77, contexto 20 velas alcista,
  contexto 50 velas bajista, sin ruptura alcista confirmada de 20 velas.
- 10:09: ID 14577867937, IMPULSO/RETROCESO_Y_REANUDACION, score 81.5, RSI 72.13,
  contexto 20 velas alcista, contexto 50 velas bajista, sin ruptura alcista confirmada.

En el código anterior, el castigo de tendencia contraria solo se aplicaba cuando
TANTO el contexto de 20 como el de 50 velas eran contrarios. Si 20 velas intentaban
subir y 50 velas seguían bajistas, no se aplicaba castigo. Además, RSI solo restaba
2 puntos al CALL a partir de 75; a RSI 72.13 no restaba nada.

CAMBIOS
1. Añade penalización gradual por extensión RSI (por defecto comienza en 70 y llega
   al máximo de 8 puntos en 80).
2. Conserva una penalización parcial cuando el contexto de 50 velas contradice la
   señal aunque el contexto de 20 velas esté girando.
3. Añade un guard experimental: no autoriza lógicas de continuación
   (IMPULSO, PRESION_5_VELAS, RETROCESO_Y_REANUDACION) cuando:
   - RSI >= 72 para CALL (o RSI <= 28 para PUT, por simetría),
   - el contexto de 50 velas contradice la dirección,
   - el contexto de 20 velas ya intenta ir en la dirección de la señal,
   - y no hay ruptura confirmada del rango de 20 velas.
4. No aplica ese guard a RECHAZO_EN_SOPORTE, RECHAZO_EN_RESISTENCIA ni a
   BARRIDO_Y_RECUPERACION. Así se preservan los patrones de reversión/rechazo
   que ya han tenido operaciones ganadoras.
5. Registra features incluso cuando una candidata queda bloqueada, en signal_features,
   para que pueda analizarse posteriormente sin crear una operación ni una señal sombra
   de resultado ficticio.

SEGURIDAD Y CONFIGURACIÓN CONSERVADAS
- Cuenta PRACTICE (el código de conexión fija PRACTICE).
- GBPUSD-OTC como único par preferido.
- Importe fijo 500.
- Expiración 1 minuto.
- Máximo 1 orden por minuto.
- Sin martingala ni progresión.
- No se activa automáticamente ninguna propuesta del motor evolutivo.
- No se eliminan ni reinician tablas ni historiales PostgreSQL.

DESPLIEGUE
1. Haz una copia de seguridad de los archivos actuales en GitHub.
2. Sustituye los seis módulos Python por los del paquete, conservando exactamente
   sus nombres: bot.py, strategy.py, learning.py, evolution.py, candle_memory.py,
   ai_model.py.
3. Sustituye requirements.txt por el incluido.
4. Mantén las variables actuales de Railway. No publiques credenciales.
5. Comprueba que el Worker ejecuta python bot.py y que la cuenta sigue en PRACTICE.
6. Revisa los logs de inicio y los mensajes CONTINUATION_EXTENSION_GUARD.

PRUEBAS
El paquete fue compilado y las cinco pruebas unitarias del guard pasaron.
Este filtro es experimental: reduce dos patrones que coinciden con las dos pérdidas
observadas, pero no demuestra rentabilidad futura. Mantener PRACTICE y recopilar
más resultados antes de cualquier cambio adicional.


EVOLUCIÓN V2 (27-12-2026)
-------------------------
Hallazgo nuevo en los logs:
- GBPUSD-OTC CALL, vela 10:20, puntuación 69.4, resultado LOSS (-500).
- La resistencia estaba a 0.000145 del cierre y el rango típico era 0.000560:
  solo 0.259 rangos de recorrido disponible.
- El motor anterior aplicó una penalización de 5.5 puntos, pero permitió el CALL.

Cambio V2:
- Las lógicas de continuación (IMPULSO, PRESION_5_VELAS y
  RETROCESO_Y_REANUDACION) quedan en observación si el recorrido hasta la
  zona contraria es inferior a 0.30 rangos típicos y no existe ruptura
  confirmada de 20 velas.
- Se preservan los patrones de reversión/rechazo y los breakouts confirmados.
- Las candidatas bloqueadas se guardan como learning_shadow, sin enviar orden,
  y se resuelven con la vela M1 siguiente. Sus resultados no se mezclan con
  P&L real del broker.
- evolution.py conserva los diagnósticos del filtro en signal_features.

Validación:
- Ejecutar: python -m unittest -v test_strategy_guard.py
- La suite V2 contiene 10 pruebas.
- Mantener PRACTICE. El umbral de 0.30 es experimental y deberá revisarse
  con suficientes señales sombra; no representa una garantía de rentabilidad.
