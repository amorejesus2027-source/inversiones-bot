BOT IQ OPTION — PRIMEROS 7 PARES OTC M1 — PRACTICE
Fecha: 27-12-2026

OBJETIVO
Esta versión analiza y puede ejecutar únicamente los primeros siete activos visibles en la captura del usuario, en este orden:
1. XAUUSD-OTC
2. EURGBP-OTC
3. USDCHF-OTC
4. AUDCAD-OTC
5. GOOGLE/MSFT-OTC (nombre técnico del catálogo para Alphabet/Microsoft)
6. USDZAR-OTC
7. USDSGD-OTC
Cualquier otro par queda fuera del análisis/ejecución por la lista cerrada y una segunda comprobación antes de enviar la orden. Cada activo conserva estadísticas independientes en PostgreSQL.

BASE ESTADÍSTICA DISPONIBLE (learning_shadow; simulaciones, no P&L del broker)
- USDSGD-OTC PUT: 48 ganadas, 20 perdidas, 68 muestras; 70,59%.
- USDSGD-OTC CALL: 35 ganadas, 19 perdidas, 54 muestras; 64,81%.
Estos porcentajes provienen de señales sombra resueltas con la vela M1 siguiente.
No equivalen a operaciones reales ni garantizan resultados futuros.

DECISIÓN DE DISEÑO
- Se especializa el par, pero se conserva el motor V2 de análisis y sus filtros.
- No se aplican todavía umbrales por fuerza/dirección inferidos de las muestras: los
  rangos provienen de señales históricas y no prueban que un umbral siga funcionando
  con la versión actual del motor. Se recopilará una nueva muestra específica de V2.
- No se eliminan pares ni historiales antiguos de PostgreSQL.
- No se cambian tablas, columnas ni credenciales.

SEGURIDAD CONSERVADA
- Cuenta PRACTICE (el código V2 selecciona PRACTICE).
- Importe fijo 500.
- Expiración 1 minuto; velas M1.
- Máximo 1 orden por minuto.
- Sin martingala ni progresión.
- Los siete activos se analizan cuando IQ Option los confirme abiertos en TURBO y reconocidos por la API. Si alguno no está disponible/reconocido, se omite y queda reportado en logs; no se sustituye por otro.
- El resto de pares queda bloqueado.
- Máximo siete pares analizados por ciclo y una sola orden total por minuto. La orden puede proceder del primer candidato elegible encontrado; no se envían siete órdenes.
- Filtro adicional de continuaciones: bloquea cuando M5 y el contexto de 50 velas
  contradicen la señal sin ruptura, o cuando el cuerpo de la vela es inferior al 35%
  sin ruptura. No se aplica a patrones de rechazo/reversión.
- El motor evolutivo continúa generando propuestas inactivas; no cambia parámetros
  activos automáticamente.

ARCHIVOS
- bot.py
- strategy.py
- learning.py
- evolution.py
- candle_memory.py
- ai_model.py
- requirements.txt
- test_strategy_guard.py
- test_usdsgd_profile.py

INSTALACIÓN
1. Haz backup del repositorio actual.
2. Sustituye los archivos con los nombres exactos de este paquete en la raíz de GitHub.
3. Conserva las variables actuales de Railway; no pegues credenciales en el código.
4. Verifica que el Worker siga ejecutando: python bot.py
5. Despliega y revisa que el log indique USDSGD-OTC / XAUUSD-OTC y PRACTICE.
6. Comprueba el log UNIVERSO OTC UTILIZABLE: debe mostrar hasta 7 pares seleccionados.
   Los activos no reconocidos por iqoptionapi se omiten con advertencia; no se inventan alias.

VALIDACIÓN LOCAL
python -m unittest -v test_strategy_guard.py test_usdsgd_profile.py

No activar REAL. Primero recopilar operaciones PRACTICE y comparar resultados reales
liquidados del broker con las señales sombra, sin mezclarlos.
