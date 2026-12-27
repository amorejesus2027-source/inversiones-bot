# Auditoría de conciliación de órdenes IQ Option

## Alcance

Esta auditoría estudia cómo recuperar el ID de una compra aceptada cuando el Worker se reinicia entre la respuesta del broker y la actualización de `trade_history`. No ejecuta órdenes ni consulta una cuenta real.

## Evidencia confirmada en la dependencia fijada

Dependencia: `iqoptionapi` commit `8a903cc094a74af1ed935a56a2d6b5a9ed3319d7` (versión upstream 7.1.1).

En `iqoptionapi/stable_api.py`:

- `get_optioninfo_v2(limit)` llama `self.api.get_options_v2(limit, "binary,turbo")`.
- Después espera en un bucle hasta que `self.api.get_options_v2_data` deje de ser `None`.
- `check_win_v3()` usa el resultado de `get_optioninfo_v2(10)` y accede a `result['msg']['closed_options'][0]`.

En `iqoptionapi/ws/chanels/api_game_getoptions.py`:

- La petición `get-options` envía `limit`, `instrument_type` y `user_balance_id`.
- El método por sí solo no documenta un contrato estable de campos para identificar inequívocamente una compra pendiente.

En `iqoptionapi/api.py`:

- `get_options_v2_data` es un atributo compartido/mutable del objeto API.
- La respuesta se almacena en ese atributo. La librería no ofrece aquí una espera con timeout en `stable_api.get_optioninfo_v2()`.

## Riesgos identificados

1. `get_optioninfo_v2()` puede esperar indefinidamente; no debe llamarse directamente desde el ciclo M1 ni desde el Worker de liquidación sin aislamiento y timeout.
2. El ejemplo interno de `check_win_v3()` mira solo el primer elemento de `closed_options`; no es un algoritmo de conciliación de varias órdenes.
3. La lista consultada incluye opciones cerradas, por lo que una operación que siga abierta puede no aparecer.
4. Coincidencia por par + importe + dirección + hora aproximada no es una identidad. Dos compras legítimas pueden compartir esos atributos.
5. El token `execution_token` se genera localmente y no se transmite a IQ Option; no puede buscarse directamente en el historial del broker.

## Política de conciliación segura

No actualizar automáticamente una intención `unknown` o `submitting` con un ID candidato salvo que se cumplan todas estas condiciones:

- El registro del broker contiene un ID de orden no vacío y estable.
- Los campos de activo, importe, dirección y tiempo de apertura están presentes y se han validado contra una muestra real, saneada, de la cuenta y del tipo de contrato usado por `iq.buy()`.
- El candidato está dentro de una ventana temporal acotada desde `submitted_at`.
- Existe exactamente un candidato compatible para esa intención.
- Ese candidato no es compatible con ninguna otra intención sin conciliar.
- La asociación se escribe con una actualización SQL condicional y transaccional, comprobando que la intención sigue en estado `submitting` o `unknown` y que el ID del broker no está ya asignado.

Si falta un campo, hay más de un candidato, hay dos intenciones compatibles o no se puede determinar el tipo de contrato, el sistema debe abstenerse, conservar la intención como `unknown` y emitir una alerta. Nunca debe inventar un ID ni liquidar con una asociación ambigua.

## Siguiente requisito para implementar el matcher

Obtener una muestra real de solo lectura, con datos personales y credenciales eliminados, de la respuesta completa de `get_options_v2` / `get_optioninfo_v2` y, si existe, de posiciones abiertas. La muestra debe conservar nombres de campos, tipos, IDs de orden, activo, importe, dirección, timestamps y tipo de instrumento. No incluir email, token, cookies, saldo ni identificadores de cuenta.

Hasta disponer de esa muestra, no se añade un matcher automático: inventar el esquema o sus campos podría asociar el resultado a la operación equivocada.
