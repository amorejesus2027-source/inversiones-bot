BOT IQ OPTION — PRIMEROS 7 PARES DE LA CAPTURA — M1 / PRACTICE

PARES AUTORIZADOS (en el orden mostrado en la captura)
1. XAUUSD-OTC
2. EURGBP-OTC
3. USDCHF-OTC
4. AUDCAD-OTC
5. GOOGLE/MSFT-OTC (nombre técnico de IQ Option para Alphabet/Microsoft)
6. USDZAR-OTC
7. USDSGD-OTC

FUNCIONAMIENTO
- El worker consulta el catálogo OTC TURBO y analiza hasta los siete pares que estén abiertos y que también estén reconocidos por la versión instalada de iqoptionapi.
- Si un activo aparece abierto en la plataforma pero no está en el catálogo ACTIVES de iqoptionapi, el bot lo omite y deja una advertencia en Railway. No inventa símbolos ni fuerza una orden.
- Puede ejecutar como máximo UNA operación total por minuto, no una por cada par.
- Importe fijo: 500.
- Expiración: 1 minuto.
- Cuenta: PRACTICE; el código selecciona PRACTICE al conectar.
- Sin martingala ni progresión.
- Los filtros de estrategia permanecen activos. No se relajan para aumentar artificialmente el número de operaciones.
- El motor evolutivo y la IA supervisada permanecen en modo de propuesta/sombra; no autorizan órdenes.

IMPORTANTE SOBRE XAUUSD-OTC
En registros previos, XAUUSD-OTC apareció en el catálogo TURBO, pero no en ACTIVES de iqoptionapi. Esta versión no puede garantizar que ese par sea analizable hasta que el nombre sea reconocido por la API. Si vuelve a aparecer la advertencia, se necesitará actualizar/corregir el mapeo del activo con evidencia del catálogo real; no se debe sustituir por otro símbolo a ciegas.

INSTALACIÓN
1. Haz una copia de seguridad del repositorio GitHub actual.
2. Descomprime el ZIP y copia todos los archivos a la raíz del repositorio, reemplazando los archivos con el mismo nombre.
3. Conserva las variables de entorno existentes de Railway. No pegues credenciales en el código ni las compartas.
4. Confirma que el servicio Worker ejecute `python bot.py`.
5. Sube los cambios a GitHub y espera el nuevo deploy de Railway.
6. Revisa los Deploy Logs. Debes encontrar `UNIVERSO OTC UTILIZABLE` y verificar cuántos pares quedaron seleccionados.
7. Comprueba que la cuenta siga en PRACTICE antes de permitir operar.

VALIDACIÓN LOCAL
`python -m py_compile bot.py strategy.py learning.py evolution.py candle_memory.py ai_model.py`
`python -m unittest -v test_strategy_guard.py test_usdsgd_profile.py`

No se garantiza rentabilidad. Primero valida resultados y liquidaciones reales del broker en PRACTICE. No cambies a REAL.
