# Dialectos y Compatibilidad

Este documento define cómo debe evolucionar `mongoeco` para soportar
versiones futuras de MongoDB y distintas superficies de compatibilidad con
PyMongo sin duplicar la suite ni dispersar `if version == ...` por todo el
core.

Para una guía de uso orientada a configuración de aplicación, testing local y
CI, ver [COMPATIBILITY.md](COMPATIBILITY.md).

---

## 1. Principio General

La compatibilidad futura se gestiona en **dos ejes separados**:

* **Dialecto de servidor MongoDB**:
  define la semántica de MQL y del comportamiento observable del motor.
* **Perfil de API PyMongo**:
  define la superficie pública y los matices de compatibilidad del driver
  Python.

No deben mezclarse.

`pymongo` instalado en el entorno **no** determina la semántica del servidor.
Un mismo `pymongo` puede hablar con MongoDB 7.0, 8.0 o versiones posteriores.
Por tanto:

* la semántica del core debe depender del **dialecto MongoDB**
* la compatibilidad de la API pública debe depender del **perfil PyMongo**

Ambos ejes ya exponen resolución estructurada y metadata pública en cliente,
base de datos y colección.

---

## 2. Dialectos de MongoDB

### Objetivo

Evitar una arquitectura de "baseline + parches ad hoc" repartidos por todo el
código.

### Modelo

Se define una familia de dialectos semánticos, por ejemplo:

* `MongoDialect70`
* `MongoDialect80`
* `MongoDialect90`

La resolución pública actual del dialecto ya usa una estructura explícita
(`MongoDialectResolution`) para reflejar baseline, alias explícito o instancia
explícita.

Cada dialecto encapsula solo los puntos de decisión que realmente pueden
cambiar entre versiones:

* truthiness de expresiones
* comparación de valores y edge cases BSON
* soporte o rechazo de operadores
* validación de payloads
* diferencias entre error y no-op
* reglas sutiles de proyección, update y agregación

Los dialectos y perfiles oficiales siguen siendo **dataclasses inmutables**,
pero sus versiones concretas ya no dependen de `__init__` manuales ni de
mutaciones con `object.__setattr__`. La identidad por versión vive en defaults
de clase, y los deltas viven solo en hooks o catálogos declarativos.

Además del comportamiento ejecutable, el catálogo oficial puede registrar
**flags de comportamiento versionados** para diferencias reales documentadas.

Esto sirve para:

* fijar el contrato en tests y documentación
* preparar un hueco de diseño antes o durante su conexión al core
* evitar introducir un delta artificial solo para “usar” el dialecto

Primer ejemplo registrado:

* `MongoDialect70.null_query_matches_undefined() -> True`
* `MongoDialect80.null_query_matches_undefined() -> False`

Este delta también vive en `MONGODB_DIALECT_BEHAVIOR_FLAGS` como dato
inmutable de módulo. `mongoeco` ya modela un valor `UNDEFINED` propio y este
delta ya está conectado al runtime en el perímetro actualmente soportado:

* igualdad por `null` y `$eq`
* `$in` que incluye `null`
* `$ne` / `$nin` frente a `null` sobre `UNDEFINED` explícito
* `$lookup` con `localField` / `foreignField`

La suite local fija explícitamente la diferencia entre `7.0` y `8.0` en esos
caminos.

El campo ausente no es `UNDEFINED` explícito. `$ne: null` y `$nin: [null]`
excluyen campos ausentes en 7/8/9; esta regla común no depende del hook.
Las capturas de `semantic_query_matching` verifican también estas negaciones
en datos que permiten SQL y en fallback Python.

### Deltas activos hoy

| Caso | MongoDialect70 | MongoDialect80 | Hook implicado | Runtime activo | Cobertura |
|---|---|---|---|---|---|
| `null_query_matches_undefined()` | `True` | `False` | `null_query_matches_undefined()` | sí | `tests/unit/test_compat.py` |
| Igualdad query `{"field": null}` sobre `UNDEFINED` | match | no match | `null_query_matches_undefined()` | sí | `tests/unit/core/test_filtering.py` |
| `"$in": [null]` sobre `UNDEFINED` | match | no match | `null_query_matches_undefined()` | sí | `tests/unit/core/test_filtering.py` |
| `"$ne": null` con campo ausente | no match | no match | regla común, sin delta | sí | `tests/differential/semantic_query_matching_cases.py` |
| `"$nin": [null]` con campo ausente | no match | no match | regla común, sin delta | sí | `tests/differential/semantic_query_matching_cases.py` |
| `$lookup` simple con `null` vs `UNDEFINED` | iguala | no iguala | `null_query_matches_undefined()` | sí | `tests/unit/core/test_aggregation.py`, `tests/differential/*` |

La separación actual entre consulta y expresión y sus formas admitidas se
describe en [COMPATIBILITY](COMPATIBILITY.md). Las
[capturas de gramática 7/8/9](docs/evidence/semantic-refactor/expression-grammar-validation.json)
conservan también los diagnósticos por fase y el namespace de ejecución de 9.0.
Su presentación se resuelve en el adaptador común de errores, manteniendo una
sola regla semántica por familia y los contratos de sintaxis separados.

En `let` de comando, `supports_now_in_read_command_let` es true en 7 y false en
8/9: solo limita la preparación de bindings de lectura; las escrituras y el
cuerpo conservan NOW. `uses_distinct_command_request_field_name` selecciona el
nombre IDL `distinctCommandRequest.let` en 8 frente a `distinct.let` en 7/9
para el rechazo 40415. Ambos son datos/hooks registrados del dialecto. Las
[referencias y límites](docs/evidence/semantic-refactor/command-let-source-notes.md)
separan estas reglas del comportamiento de clone propio del SDK.

`supports_dynamic_get_field` es false en 7 y true en 8/9. El parser de getField
en 7 exige un nombre constante; en 8/9 el tipo del nombre se comprueba al
evaluarlo. SetField y unsetField conservan su requisito de nombre constante.
El hook pertenece al catálogo; la estructura de los argumentos y sus handlers
comparten un owner, sin interpretar el dialecto como perfil del SDK.

### Regla de implementación

El resto del core **no debe conocer números de versión**.

En vez de:

* `if version == "8.0": ...`
* `if version >= "9.0": ...`

el core debe preguntar a una abstracción de dialecto:

* `dialect.expression_truthy(value)`
* `dialect.values_equal(left, right)`
* `dialect.compare_values(left, right)`
* `dialect.supports_query_operator(name)`
* `dialect.supports_expression_operator(name)`
* `dialect.validate_projection(spec)`
* `dialect.validate_update(spec)`

Cuando el delta sea declarativo, la forma preferida es exponer catálogo y
derivar el helper:

* `dialect.query_field_operators`
* `dialect.query_top_level_operators`
* `dialect.update_operators`
* `dialect.aggregation_expression_operators`
* `dialect.bson_type_order`

Los métodos `supports_*` y `compare_values()` deben apoyarse en esos catálogos,
no duplicar listas o tablas embebidas localmente.

### Contrato de mantenimiento

La metadata del catálogo y el comportamiento ejecutable no deben divergir.

Reglas:

* los flags públicos de comportamiento deben derivarse de los hooks reales del
  dialecto o del perfil, no mantenerse a mano como una segunda verdad
* las capacidades declarativas públicas también deben derivarse de los objetos
  oficiales del catálogo, no replicarse en matrices manuales paralelas
* las majors soportadas deben derivarse del catálogo oficial hardcoded, no de
  constantes sueltas sin relación con el registro real
* cualquier delta nuevo debe registrarse en esta tabla con:
  * caso observable
  * hook implicado
  * cobertura exacta
  * estado de runtime activo

La suite ya incluye tests de contrato específicos en:

* `tests/unit/test_compat.py`
* `tests/unit/test_compat_contract.py`

### Baseline de desarrollo

La baseline semántica actual del proyecto es:

* **MongoDB 7.0**

Esto implica:

* la suite principal diaria se ejecuta contra la baseline 7.0
* las divergencias futuras se expresan como **deltas de dialecto**
* MongoDB 8.0 y posteriores se incorporan como compatibilidad adicional, no
  como redefinición inmediata de toda la base

---

## 3. Perfiles de Compatibilidad con PyMongo

### Problema

La compatibilidad con PyMongo no debe modelarse como "adaptarse a la versión
instalada de `pymongo`" de forma implícita y global.

Eso sería frágil porque mezcla:

* semántica del servidor
* superficie del cliente Python
* entorno local del desarrollador

### Propuesta

Introducir una segunda abstracción, separada del dialecto MongoDB:

* `PyMongoProfile49`
* `PyMongoProfile411`
* `PyMongoProfile413`
* perfiles futuros si aparece una divergencia real adicional

Este perfil controla:

* nombres y disponibilidad de métodos públicos
* shape de resultados
* validaciones de API
* mensajes y tipos de error compatibles
* superficie de cursor y colecciones

Pero **no** controla:

* comparación BSON
* truthiness
* semántica de operadores MQL
* reglas del servidor

### Recomendación de configuración

La aplicación debería poder fijar ambos ejes de forma explícita:

* `mongodb_dialect="7.0"`
* `pymongo_profile="4.9"`

o bien:

* `mongodb_dialect=MongoDialect70()`
* `pymongo_profile=PyMongoProfile49()`

### Qué no se recomienda

No se recomienda que `mongoeco` "se case" automáticamente con la versión
instalada de `pymongo` como única fuente de verdad.

Eso puede servir solo como conveniencia opcional para seleccionar un perfil de
API, pero nunca como fuente de verdad de la semántica del servidor.

### Prioridad de resolución recomendada

1. valor explícito dado por la aplicación
2. fallback por defecto del proyecto

Para el perfil PyMongo:

1. valor explícito dado por la aplicación
2. autodetección opcional de la versión instalada de `pymongo`

### Estado actual del catálogo

El catálogo oficial hardcoded del repo modela hoy:

* `4.9` como baseline de API pública
* `4.11` como primer perfil con delta activo: `update_one(sort=...)`
* `4.13` como perfil posterior compatible, hoy sin un segundo delta activo adicional
* `4.17` como perfil posterior compatible
* `4.18` con validación temprana de argumentos reservados de agregación
* `4.19` con política de resolución de hosts SRV
* `4.20` con las capacidades de `4.19`

La autodetección `pymongo_profile="auto-installed"` mapea:

* `4.9` a `4.10` -> `PyMongoProfile49`
* `4.11` a `4.12` -> `PyMongoProfile411`
* `4.13` a `4.16` -> `PyMongoProfile413`
* `4.17` -> `PyMongoProfile417`
* `4.18` -> `PyMongoProfile418`
* `4.19` -> `PyMongoProfile419`
* `4.20` -> `PyMongoProfile420`
* minor posteriores dentro de `4.x` -> último perfil conocido, con metadata
  explícita de fallback; el modo estricto exige una minor registrada

Versiones anteriores a `4.9` y series mayores desconocidas no se aceptan silenciosamente.

También existe `pymongo_profile="strict-auto-installed"` para entornos donde la
instalación local debe encajar exactamente en un perfil registrado y cualquier
minor nueva debe fallar de forma explícita.

---

## 4. API Recomendada

La forma más sana de evolucionar esto es permitir una API explícita y estable.

### Estado actual

Este repositorio ya implementa la **infraestructura mínima pública**:

* `mongoeco.compat` expone dialectos y perfiles base
* el catálogo oficial vive en constantes inmutables de módulo
* `AsyncMongoClient` y `MongoClient` aceptan `mongodb_dialect` y
  `pymongo_profile`
* `Database` y `Collection` propagan la configuración efectiva

Lo que **aún no se ha hecho** de forma masiva es mover cada decisión semántica
del core a objetos de dialecto. Esa es la siguiente fase del refactor.

Ejemplo conceptual:

```python
AsyncMongoClient(
    engine,
    mongodb_dialect="7.0",
    pymongo_profile="4.9",
)

MongoClient(
    engine,
    mongodb_dialect="7.0",
    pymongo_profile="4.9",
)
```

También puede aceptarse una forma más avanzada:

```python
AsyncMongoClient(
    engine,
    mongodb_dialect=MongoDialect70(),
    pymongo_profile=PyMongoProfile49(),
)
```

### Modo `auto`

Se puede admitir, pero debe ser **opt-in** y con alcance acotado:

* `pymongo_profile="auto-installed"`

Restricciones:

* `auto-installed` solo debe ajustar la capa de API pública
* ningún modo `auto` debe cambiar silenciosamente la semántica del core sin que
  quede claro en logs o configuración efectiva

### Catálogo hardcoded e inmutable

El registro oficial de dialectos y perfiles vive en código como datos
inmutables de módulo:

* instancias singleton oficiales por versión
* alias oficiales de resolución
* pequeñas matrices de capacidades
* flags de comportamiento versionados

Eso da:

* tipado fuerte
* refactor seguro
* tests directos
* cero dependencia de configuración dinámica externa

Lo que no debe existir es un "dialecto activo global" mutable a nivel de
proceso. La selección efectiva sigue perteneciendo al cliente o a su contexto.

---

## 5. Estrategia de Tests

### Suite principal

La suite actual se conserva como suite principal de baseline.

Se divide conceptualmente en:

* **tests invariantes**:
  casos que deben comportarse igual en todos los dialectos soportados
* **tests versionados**:
  solo para zonas donde realmente exista una divergencia entre versiones
* **tests de rechazo explícito**:
  casos fuera de perímetro que deben fallar de forma clara y estable

### Regla clave

No se debe duplicar toda la suite para cada versión.

La estrategia correcta es:

* una suite principal compartida
* pocos tests parametrizados por dialecto
* runner diferencial contra Mongo real por versión

### Testing diferencial real

El repositorio ya incluye una capa opcional compartida:

* `tests/differential/_real_parity_base.py`
* `tests/differential/mongodb7_real_parity.py`
* `tests/differential/mongodb8_real_parity.py`
* `tests/differential/mongodb9_real_parity.py`
* `scripts/run_mongodb_real_differential.py`
* `scripts/run_mongodb7_differential.py`
* `scripts/run_mongodb8_differential.py`

Esta capa compara `mongoeco` contra un servidor real de MongoDB 7.0, 8.0 o 9.0 en
casos de alto riesgo semántico.

El runner exige una suite no vacía, conexión efectiva, versión y FCV exactas,
y cero omisiones. Los deltas 8.0→9.0 tienen un corpus independiente de 154
casos por versión, capturado también en 7.0; las fixtures históricas se
conservan. Véase [captura y reproducción](docs/mongodb9-pymongo418.md).

El corpus de revisión añade 72 casos por versión; los de garantías 4.9.0
añaden 54 casos semánticos y cuatro de índices. La
[matriz vigente de cobertura efectiva](tests/fixtures/capture_coverage/semantic_and_index_guarantees.json)
identifica exactamente qué dialectos, fachadas, motores y rutas comparan cada
captura y cuáles son únicamente caracterización o comparaciones de un subset.

### Filosofía de cobertura

Los tests no deben modelar una versión entera del producto como una copia
completa. Deben modelar:

* invariantes
* divergencias
* frontera de soporte

---

## 6. Flujo de Desarrollo Recomendado

### Día a día

* trabajar sobre la baseline `MongoDialect70`
* ejecutar la suite local normal
* usar tests versionados solo cuando una diferencia entre versiones ya exista o
  sea deliberada

### Al introducir una diferencia nueva

1. reproducirla con test diferencial contra Mongo real
2. decidir si es:
   * invariante
   * delta de 8.0
   * delta de 9.0
3. encapsular la decisión en el dialecto
4. añadir el test versionado mínimo necesario

### CI recomendada

* **CI normal**:
  suite local principal
* **CI diferencial**: matriz compartida contra MongoDB 7.0, 8.0 y 9.0,
  con imágenes fijadas por digest y FCV comprobada. Es obligatoria al entregar
  una release y se ejecuta también semanalmente o por etiqueta de PR.
* **Perfiles PyMongo**: siete versiones oficiales en entornos independientes.

Esto evita convertir cada PR en una batería pesada de integración externa.

---

## 7. Qué Evitar

* dispersar `if version == ...` por módulos del core
* inferir semántica del servidor a partir de la versión instalada de `pymongo`
* duplicar suites enteras por versión
* mezclar compatibilidad de API Python con semántica MQL
* introducir diferencias de versión sin dejar test diferencial o test
  versionado asociado

---

## 8. Estado Actual

En el punto actual del proyecto:

* la baseline efectiva es **MongoDB 7.0**
* la suite local principal está verde y con cobertura completa
* existe un arnés diferencial compartido para MongoDB 7.0, 8.0 y 9.0
* la arquitectura de dialectos y perfiles de PyMongo ya existe como capa de
  ejecución pública y como punto de extensión del core
* ya hay un primer delta versionado registrado en el catálogo oficial y
  conectado a comportamiento activo del motor

`MongoDialect90` incorpora políticas compartidas para variables de arrays,
conversiones escalares con base, ventanas de fechas, densify, validaciones de
shape y metadata de índices. Hereda el subset de 8.0 y conserva el fallback
semántico de SQLite; no amplía el SPI ni las capacidades wire. Los límites y
las pruebas que acreditan cada diferencia viven en
[la guía 9.0/4.18](docs/mongodb9-pymongo418.md).

Esto permite cerrar la fase actual sin rediseñar la suite, y a la vez deja una
dirección clara para soportar MongoDB 8/9 y compatibilidad de API con PyMongo
sin perder control del desarrollo.
