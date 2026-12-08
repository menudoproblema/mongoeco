# Compatibility Guide

Arquitectura relacionada:

* [docs/architecture/index.md](docs/architecture/index.md)
* [docs/architecture/testing-and-compatibility.md](docs/architecture/testing-and-compatibility.md)

## Versiones de Python

Desde 4.10.0, Mongoeco admite oficialmente CPython **3.13, 3.14 y 3.15**.
El mínimo sigue siendo `>=3.13`. El soporte de Python 3.13 finaliza en
**octubre de 2028**, según la [política de soporte](docs/python-support.md).

El extra [`pytest`](docs/pytest.md) proporciona fixtures de URI y clientes
PyMongo reales sobre el proxy wire local. Su matriz incluye clientes
sync/async, Memory/SQLite y ejecución paralela; conserva los límites wire y de
dialecto del paquete y no sustituye los imports del consumidor.
La versión del intérprete es independiente de `mongodb_dialect` y
`pymongo_profile`.

Esta guía resume cómo configurar `mongoeco` cuando quieres controlar:

* la semántica objetivo de MongoDB (`mongodb_dialect`)
* la superficie pública objetivo de PyMongo (`pymongo_profile`)

Tambien expone ya un tercer eje publico de descripcion interoperable:

* el capability model CXP canónico para `database/mongodb`

Regla importante:

* el export publico de compatibilidad y los bloques `cxp` de `explain()` se
  proyectan desde ese modelo canónico;
* el bloque `cxp` publica capabilities canónicas, operaciones públicas de
  primer nivel y metadata estructurada del subset real cuando el lenguaje de
  una operación no está soportado completo;
* el export `cxp` incluye también perfiles reutilizables recomendados, como
  `mongodb-text-search` para tests de `$search` textual sin exigir
  `vector_search`, y `mongodb-platform` para consumers que quieran apoyarse en
  metadata canónica de `collation`, `persistence` y `topology_discovery`;
* si solo quieres el catálogo de perfiles reutilizables, la API pública
  expone `export_cxp_profile_catalog()`, y si quieres ese mismo catálogo con
  soporte evaluado contra el runtime público actual, expone también
  `export_cxp_profile_support_catalog()`;
* si quieres consumir la surface pública desde el punto de vista de las
  operaciones (`find`, `update_one`, `aggregate`), también expone
  `export_cxp_operation_catalog()`;
* eso permite hacer gating simple de tests o recursos desde tooling externo,
  sin que `mongoeco` tenga que negociar características ni resolver instancias;
* esos perfiles se exportan con requisitos estructurados
  (`capabilityName`, `requiredOperations`, `requiredMetadataKeys`) y
  `explain()` deja visible tanto el perfil mínimo aplicable como sus
  requisitos estructurados y los perfiles compatibles más amplios cuando puede
  inferirse honestamente;
* `local_runtime_subsets` sigue existiendo por compatibilidad documental, pero
  ya no es la fuente primaria de verdad.

## 1. Dos ejes distintos

`mongoeco` separa dos conceptos:

* `mongodb_dialect`
  * controla semántica observable del servidor
  * ejemplos: comparación con `null`, tratamiento de `undefined`, validaciones y deltas de MQL
* `pymongo_profile`
  * controla compatibilidad de la API Python
  * ejemplos: parámetros aceptados por métodos públicos o diferencias pequeñas de superficie

La versión instalada de `pymongo` **no** decide la semántica del servidor MongoDB.

### Variables de ejecución

Los dialectos MongoDB `7.0`, `8.0` y `9.0` declaran `$$NOW` como variable de sistema
efectiva. Cada comando real captura una fecha UTC naïve, truncada a milisegundos,
y reutiliza ese valor en sus filtros `$expr`, actualizaciones por pipeline,
agregaciones y subpipelines. Esta semántica pertenece al dialecto MongoDB y no
varía con el perfil PyMongo.

Las variables de usuario `let` son efectivas en `find` y `count_documents`,
además de las operaciones de escritura y `aggregate` que ya las declaraban. No
se declara `let` en `distinct`; aun así, `distinct` captura su propio `$$NOW`.
Una variable no definida falla con `OperationFailure` código `17276`.

`let` de comando evalúa sus expresiones en orden antes de examinar documentos;
un binding posterior puede usar uno anterior. Rechaza acceso al documento incluso
sin filas o en ramas inactivas, y conserva los valores de `$literal`. Los bindings
internos ya evaluados no se reinterpretan. En bulk, el rechazo respeta la frontera
de cada sentencia y sus efectos previos; un lote de solo inserts ignora let.
Raw `count` y `distinct` rechazan la opción con 40415; `count_documents` sí la
admite mediante aggregate. En lecturas, `let: {x: '$$NOW'}` funciona en 7 y falla
con 51144 en 8/9; las escrituras lo admiten en los tres dialectos. Esta diferencia
no afecta a `$$NOW` en el cuerpo. Las
[capturas y límites de H30](docs/evidence/semantic-refactor/command-let-source-notes.md)
separan también el contrato de clone directo de la omisión de let observada en
PyMongo 4.19. Las fases completas de cursor y otros perfiles siguen pendientes.

La [corrección de ausencia](docs/semantic-parity-implementation.md) está en curso;
no declara todavía paridad de todos los consumidores. En los testigos ya
validados, los campos ausentes y `$$REMOVE` conservan *missing* durante
la evaluación, incluidas referencias por ROOT/CURRENT, variables y expresiones
compuestas. `$type` devuelve `"missing"`; comparar un ausente con null explícito
no da igualdad. Las posiciones de arrays materializan ausencia como null; los
campos de objetos la omiten. Los operadores que propagan null convierten la
ausencia en esa frontera, sin destruirla antes en las referencias. El estado
interno tiene copia estable y no puede salir como objeto Python en resultados.

La comparación numérica conserva el valor exacto del double: double `0.1` y
Decimal128 `0.1` son distintos; double `0.5` y Decimal128 `0.5` son iguales.
Comparación y claves semánticas de igualdad comparten esta regla. Los testigos
nativos cubren group, lookup e índices unique; el cierre ampliado de lectores
indexados y sus límites sigue en el
[registro de implementación](docs/semantic-parity-implementation.md).

Los predicados de rango MQL restringen la comparación a familias BSON
compatibles antes de usar ese orden. Los tipos numéricos comparten familia;
MinKey/MaxKey y NaN conservan las reglas de consulta capturadas del servidor.
Esto no cambia la comparación entre tipos de `$expr` ni de sort. Las rutas
interpretada, generada y SQL conservan la misma selección; los planes de
índices parciales no pueden inferir cobertura entre familias incompatibles.
Los campos ausentes siguen satisfaciendo igualdad con null y sus límites
inclusivos, y quedan excluidos de `$ne: null` y `$nin: [null]` en 7/8/9.

La corrección Decimal128 está verificada en testigos de suma, resta, producto,
división, resto y promedio, incluidas proyección, group, ventanas y escritura por
pipeline. Usa contextos propios y conserva Decimal128 hasta la salida pública.
Las expresiones aritméticas y los acumuladores mantienen conversiones distintas
desde double; Decimal128 cero es falso y `$toBool` lo admite. Los límites incluyen
subnormales, overflow decimal, infinitos y NaN. La revisión de funciones numéricas
avanzadas tiene capturas nativas de abs, raíces, exponenciales, logaritmos,
potencias y cuantización, incluidos límites y operandos generados. Los pasos
intermedios de redondeo y el delta de logaritmos de bases 2/10 entre dialectos
7/8 y 9 se conservan. La suma y el promedio comparten un estado compensado de
memoria constante y acumulan decimales por separado. Los testigos cubren
cancelación, promociones, arrays ignorados por group y ventanas con eliminación
de miembros. La preparación conserva la finalización distinta de promedios
int64 entre grupos SBE y clásicos, incluido el delta de prefijos entre 8 y 9.
Las capturas cubren 31 contextos y la regla se conserva al dividir el pipeline,
usarlo con provenance o serializar el estado de grupo por spill. El cierre de
H26 es focal; H24 y los consumidores pendientes siguen en el registro.
No se declara paridad completa de toda la familia numérica.

Los testigos de H27 verifican promoción int64 a double en expresiones de
agregación y rechazo código 2 en `$inc`/`$mul`, con atomicidad por documento y
efectos parciales de update-many/bulk. La división no decimal y las funciones
exp/sqrt/ln/log10 devuelven double también con entradas int64. La conversión
aritmética double a decimal conserva quince cifras, incluidos ceros finales.
El resto double conserva cero con signo y valores finitos con divisor infinito;
MongoDB 7 conserva su regla distinta para divisor double integral sobre entero.
Asignación y replacement observan tipo/ancho, cohorte y cero con signo; los
modificadores aritméticos aplican su regla propia de no-op y NaN. Esta cobertura
no cierra paths/broadcast, gramática ni toda la frontera BSON pública.

La gramática de expresión rechaza `$exists`, `$elemMatch`, `$all` y `$nin`,
también sin filas y dentro de subpipelines. Sus formas de consulta siguen
funcionando fuera de `$expr`; no se reinterpretan como expresiones. Las formas
field-bound de `$and`/`$or` deben expresarse mediante operadores de agregación
válidos. Los objetos literales conservan su veracidad nativa. `$not` admite
argumento directo o array unario; `$and`/`$or` admiten argumento escalar. `$last`
y `$first` sobre arrays comparten las reglas de ausencia/null, array vacío y
rechazo de escalares; `$arrayElemAt` admite índices numéricos integrales que
quepan en int32, incluidos double/decimal/int64.

Las familias migradas validan aridad antes de leer filas y conservan las
diferencias nativas entre parseo, optimización de constantes y evaluación.
`$in` con segundo argumento null/ausente o no array falla con código 40081.
Los updates por pipeline no optimizan indiscriminadamente constantes antes de
saber si hay documentos que actualizar. El alcance y los pendientes de
validación restante y `let` de comando están en el registro de B04; no se
declara completada toda la gramática ni el transporte de errores de B08.

La forma objeto de getField exige `field` e `input`; su forma abreviada usa
CURRENT y conserva la ausencia cuando el input no contiene el campo o no es un
objeto. El nombre debe ser constante en 7 y puede ser dinámico en 8/9; los
nombres no string se rechazan en su fase nativa. SetField/unsetField validan
estructura y nombre constante incluso sin filas. Los acumuladores unarios
migrados rechazan arrays sintácticos en group/bucket (40237); un array literal
se expresa con `$literal`. Las ventanas conservan su contrato distinto.
Las claves numéricas de igualdad también tienen codificación canónica: spill
no separa valores iguales por cero con signo o escala decimal. Esto no cambia
la identidad física BSON ni las reglas de no-op de escritura.

El orden BSON de documentos compara, para cada posición, el tipo del valor,
el nombre del campo y después su valor recursivo. Conserva el orden de inserción
de claves; la collation modifica valores de texto, no nombres de campos. La
misma regla sirve a expresiones, ordenación, filtros e índices parciales, sin
confundir las marcas internas de ownership con tipos BSON distintos.

`$currentDate` conserva su evaluación por documento y su contador de
`timestamp`; las fechas de tipo `date` se truncan a milisegundos para respetar
la precisión BSON.

`bulk_write` acepta los seis modelos oficiales de PyMongo (`InsertOne`,
`UpdateOne`, `UpdateMany`, `ReplaceOne`, `DeleteOne` y `DeleteMany`) ademas de
los modelos equivalentes de `mongoeco`. Preserva `collation`, `array_filters`,
`hint` y `sort`; esta ultima opcion sigue su gate por perfil PyMongo.

Los `array_filters` de `update_one`, `update_many`, `find_one_and_update` y de
los modelos equivalentes en `bulk_write` atraviesan exactamente una vez la
frontera `DocumentCodec.to_internal()`. La normalizacion es recursiva, no muta
la entrada y aplica a los `datetime` la misma conversion UTC y precision BSON
que a los documentos persistidos, tanto en la API sync como en la async.

La ejecucion agrupa los modelos en lotes lógicos clásicos
`insert`/`update`/`delete`
de hasta 100.000 modelos: runs contiguos en modo ordenado y grupos por familia
en modo no ordenado. Cada lote comparte un `$$NOW`. La admisión divide las
secuencias de escritura según el límite de 48.000.000 bytes por mensaje y
comprueba el límite BSON de 16 MiB de la imagen que se persiste. Un error de
tamaño del mensaje puede rechazar el lote entero antes de su primera escritura.
El comando de cliente `bulkWrite` de MongoDB 8.0 queda fuera de esta cobertura.

Los reemplazos y pipelines de actualización permiten convertir el tipo BSON
numérico de `_id` cuando conserva su valor lógico. El cambio de tipo cuenta como
modificación; un segundo update idéntico es no-op. Los updates clásicos conservan
el rechazo 66. La fila convertida y sus referencias se actualizan atómicamente,
sin migrar el esquema ni cambiar el formato de archivos SQLite existentes.
Ver [alcance y contraste nativo](docs/id-bson-conversion.md).

### Frontera BSON publica

Memory y SQLite admiten una imagen BSON de hasta 16 MiB, incluido el campo
`_id` generado. Comprueban el documento que produciría una inserción,
actualización, reemplazo, upsert o `$merge` antes de modificar índices o emitir
eventos para esa escritura. El límite se aplica también con
`bypass_document_validation=True`.

Un duplicado de `_id` o de un índice único dentro de una transacción devuelve
11000 y revierte también sus escrituras anteriores. Sus claves quedan libres y
los observadores no reciben eventos de esa transacción. Si la aplicación captura
el duplicado, tanto la siguiente operación dentro de la transacción como el
intento de confirmarla reciben 251 (`NoSuchTransaction`) con la etiqueta
`TransientTransactionError`. La sesión puede iniciar otra transacción.

Un error de ejecución en una actualización, por ejemplo `$inc` sobre texto
(código 14), también aborta la transacción. Un filtro inválido puede producir
el error al consumir el cursor. La admisión de `count` como comando devuelve
263 y permite continuar. Crear un índice nuevo en una colección preexistente
también devuelve 263, pero aborta la transacción. Repetir un índice idéntico
está permitido. Un error de validación local del SDK deja la transacción
utilizable. Un commit con `UnknownTransactionCommitResult` admite reintentar
el mismo commit.

Con `WriteConcern(w=0)`, las inserciones conservan los IDs asignados por el
cliente. Los resultados de update, replace, delete y bulk tienen
`acknowledged == False`. Sus contadores y sus IDs de upsert lanzan
`InvalidOperation`. `bulk_api_result` devuelve `{}` y `find_one_and_*`
devuelve `None`, incluso si modificó una fila. Los errores locales siguen
llegando al llamador. PyMongo rechaza la sesión explícita fuera de una
transacción para estas escrituras, y rechaza `j=True` al construir el concern.
Dentro de una transacción rige la política de la transacción.

Las entradas de coleccion atraviesan una frontera BSON comun antes de llegar al
motor. Esto convierte tipos oficiales de `bson`, normaliza recursivamente los
`datetime` a UTC naive y trunca microsegundos a milisegundos. La misma regla se
aplica a documentos, filtros, replacements, updates, `let`, pipelines y modelos
bulk. Las proyecciones de lectura y los `partialFilterExpression` de indices
usan la misma normalizacion; SQLite guarda estos ultimos con el codec
reversible, no como JSON BSON-incompleto.

Las lecturas y los IDs de resultados de escritura se materializan con tipos
oficiales de PyMongo (`bson.ObjectId`, `bson.Binary`, `bson.Decimal128`,
`bson.Regex`, `bson.Timestamp` y `bson.DBRef`). Las selecciones internas de una
escritura no cruzan esa frontera publica, para conservar estable la identidad
de almacenamiento. La misma materializacion recursiva se aplica a metadata de
indices, eventos de change streams y detalles parciales de errores bulk.

Con PyMongo instalado, las respuestas decodifican BinData de subtipo 0 como
`bytes`; los demás subtipos conservan `bson.Binary`. Esto incluye lecturas,
metadatos de colección/índices, imágenes de streams y `keyValue` de errores.
Los IDs asignados de insert conservan el wrapper proporcionado por el caller;
los IDs de upsert recibidos como respuesta se decodifican. Sin el SDK se
mantiene el perfil de tipos locales. SQLite conserva los tags históricos de
almacenamiento y aplica orden BSON binario antes de `skip`/`limit`, mediante
fallback cuando el orden JSON no basta.

Los cursores de `find()` y `aggregate()` capturan su contexto inmutable,
incluido `$$NOW`, al crearse; `clone()` captura un contexto temporal nuevo. El
batching consume una unica fuente estable hasta agotarla, de modo que una
escritura concurrente no reordena ni duplica las paginas restantes. Los
cursores async son de consumo unico, admiten `to_list(length=None)`, longitudes
parciales y `close()`; las fachadas async de agregacion, metadata y change
streams tambien pueden esperarse directamente.

Los change events se publican en el orden de confirmacion de las mutaciones,
antes de cualquier espera de profiling. Si el backend local del stream no
puede registrar un evento despues de confirmar la escritura, la escritura
conserva su resultado y el hub pasa a estado degradado: los consumidores fallan
con `OperationFailure` y `change_stream_state()` expone `degraded` y
`lastPublishError`. Esto evita tanto reintentos de escrituras ya aplicadas como
una continuidad falsa del stream.

En los engines integrados, ese orden se apoya en una secuencia de commit
explicita. Memory la asigna al instalar el estado MVCC; SQLite escribe una fila
de outbox en la misma transaccion que el documento y sus indices. El journal
del change stream actua como checkpoint durable para reanudar filas confirmadas
pero aun no publicadas. Memory y SQLite aplican retencion acotada por
checkpoint, con 10.000 entradas por defecto. SQLite persiste los checkpoints
durables; los consumidores sin journal se retiran al desconectar. Si un
consumidor queda por detras del suelo compactado, falla explicitamente en vez
de continuar con una secuencia incompleta. Tambien se rechaza un checkpoint
por delante de la ultima secuencia confirmada; tras compactar todas las filas,
el suelo persistido conserva esa secuencia y evita reiniciar la historia.
La identidad idempotente de cada fila es `(operation_id, event_index)` y se
conserva tambien despues de podar el payload. Las operaciones multi-documento
comparten identidad de operacion, pero asignan un ordinal distinto a cada
mutacion aplicada. Las identidades se retienen durante la ventana
`maxEntries`; replays mas antiguos quedan fuera del contrato idempotente para
evitar un ledger sin limite.
La identidad conserva el tipo de fila y un SHA-256 del efecto semantico
serializado, incluido namespace, operacion, clave e imagen. El payload puede
ser nulo para un hueco sin perder esa identidad. Un replay solo recupera su
secuencia cuando ambos coinciden; reutilizar
`(operation_id, event_index)` para un evento o hueco distinto falla de forma
explicita, tambien tras compactar el payload.
Un mismo consumidor nunca se entrega en paralelo. Memory aplica exclusion
local por consumidor; SQLite persiste un lease renovable con owner y
generacion, de forma que dos instancias no publican simultaneamente ni pueden
confirmar un checkpoint con ownership obsoleto. Una instancia que encuentra el
lease ocupado espera y vuelve a drenar desde el checkpoint confirmado, por lo
que una solicitud concurrente no deja eventos pendientes sin disparador. El
gate process-local se comparte por ruta canonica y rechaza reentrada por otra
instancia antes de esperar el lease. El
esquema de outbox avanza mediante migraciones atomicas y rechaza versiones
futuras sin intentar un downgrade.
La entrega es at-least-once: el callback precede al checkpoint, por lo que un
fallo de heartbeat o de proceso despues del callback puede repetir esa fila.
En bases de fichero, el control plane usa una conexion independiente y nunca
confirma una transaccion de datos del caller. Los consumidores locales usan
owner de proceso y una registration TTL renovable; los journals durables no
caducan.

Los cursores de coleccion consumen snapshots `STABLE` con ownership y cierre
explicitos. `MATERIALIZED` y `LIVE` existen como politicas declarables del SPI,
pero los engines integrados no las usan para scans ordinarios. El SPI v2 exige
`EngineCapabilities`, outcomes tipados y `OperationContext`. Un engine
puede declarar `explicit_read_snapshots=True` e implementar
`open_read_snapshot`, o conservar el fallback compatible de 4.3.0 mediante
`scan_find_semantics`; el adaptador envuelve este ultimo en un snapshot estable
con la identidad de la operacion. Desde 4.7 no se infieren capabilities por
shape ni existe una ruta de compatibilidad para otro SPI de engine.
Los engines v2 pueden declarar `batch_inserts=False`; en ese caso MongoEco
degrada a inserciones individuales sin exigir una primitiva batch inexistente.
Las lecturas ordinarias rechazan snapshots que no sean `STABLE` o cuyo
`operation_id` no coincida con el contexto de apertura.
El cierre de un snapshot tiene un plazo finito configurable; si una fuente
externa no termina su cleanup, la cancelacion o el shutdown recuperan el
control y la tarea restante queda supervisada en un registro acotado.
`SnapshotLifecycle` distingue
`OPEN`, `CLOSING`, `CLOSED` y `FAILED`; `cleanup_pending` y `close_error`
permiten observar el resultado tardio sin perder excepciones de background.
`closed` solo es verdadero en `CLOSED` o `FAILED`.

### Escrituras seleccionadas y atomicidad local

La seleccion para resolver `sort` o una imagen de retorno, la revalidacion del
filtro completo, la modificacion y la captura de imagenes `before`/`after`
pertenecen a una unica primitiva del engine. Esa primitiva usa el mismo
dialecto, collation, variables `let` y contexto temporal de la operacion;
`hint` se valida dentro de la misma frontera.

Si el filtro original deja de coincidir, la operacion devuelve no-match, no
modifica ni borra el documento y no publica un change event. Este contrato se
aplica a `update_one`, `update_many`, `replace_one`, `find_one_and_update`,
`find_one_and_replace`, `delete_one`, `delete_many` y
`find_one_and_delete`. Memory garantiza atomicidad por instancia y coleccion;
SQLite la extiende a instancias que comparten el mismo fichero mediante su
transaccion de escritura. Instancias Memory independientes no comparten estado.

Los upserts de `find_one_and_update` y `find_one_and_replace` publican
`insert` incluso cuando solicitan `ReturnDocument.BEFORE`. Una coincidencia que
no modifica el documento no publica eventos de update o replacement.

### Reloj inyectable para runtimes locales

`AsyncMongoClient` y `MongoClient` aceptan `now_factory: Callable[[], datetime]
| None`. Si se proporciona, el cliente lo consulta una vez por comando real o
lote lógico y normaliza el valor a UTC naïve con precisión BSON de milisegundos.
El mismo instante alimenta `$$NOW`, `$currentDate` de tipo fecha y la caducidad
TTL. No afecta a telemetría, handshakes, perfiles ni `ObjectId`.

El contrato solo esta disponible en engines SPI v2 cuya
`EngineCapabilities.injected_clock` sea `True`; Memory y SQLite lo soportan.
Un backend externo o real sin la capability lo rechaza al construir el cliente,
para no ofrecer una falsa sensacion de determinismo.

## 1.1 Baseline soportado

`mongoeco` no persigue compatibilidad hacia atrás por debajo de estos mínimos:

* MongoDB `7.0`
* PyMongo `4.9`

Consecuencias prácticas:

* no se aceptan como objetivo de diseño semánticas específicas de MongoDB `6.x` o anteriores
* no se aceptan como objetivo de diseño firmas o comportamientos específicos de PyMongo anteriores a `4.9`
* cuando se amplía superficie pública o semántica, la referencia es siempre PyMongo `4.9+` sobre dialectos MongoDB `7.0+`

## 1.2 Subset embebido honesto

Dentro de esos ejes, `mongoeco` sigue modelando un runtime embebido/local, no
un servidor MongoDB completo.

Esto implica:

* `currentOp` y `killOp` existen solo con semántica local y best-effort;
* `vectorSearch` usa ya ANN local con `usearch` en `SQLiteEngine` y baseline
  exacta en `MemoryEngine`;
* `$merge`, `$densify` y `$fill` existen como subset explícito;
  `$merge` rechaza combinaciones incompatibles de modos con 51181 al preparar
  el pipeline, incluso vacío, y claves `_id` array con 51185 al procesarlas.
  `$densify` conserva originales en 7/8/9 y usa límites globales para `full`.
  Sus correcciones intencionales y deltas de bounds iguales/particiones vacías
  se detallan en [la guía 9.0/4.18](docs/mongodb9-pymongo418.md);
* los pipeline-style updates ya están soportados end-to-end para su subset;
* geoespacial entra ya como subset local amplio y planar;
* `$text` clásico existe ya como subset local explícito, con `textScore`
  observable pero sin pretender semántica full-text de servidor MongoDB.
* `$search` local soporta ya `text`, `phrase`, `autocomplete`, `wildcard`,
  `regex`, `exists`, `in`, `equals`, `range`, `near` y `compound`
  como subset explícito y documentado, sin pretender semántica Atlas Search
  completa.
* ese subset textual local se publica bajo el contrato estable `search-v1`;
  incluye collectors, highlight y explain locales sin prometer paridad Atlas.
* el runtime local añade ya un siguiente subset avanzado y explícito:
  * `autocomplete.tokenOrder` con `any` y `sequential`;
  * `regex.flags` con `i`, `m` y `s`;
  * `wildcard.allowAnalyzedField`;
  * `$searchMeta` con count total/lower-bound y facets simples o nombradas;
  * `$search.highlight` como metadata runtime tipada proyectable mediante
    `$meta: "searchHighlights"`. El campo BSON homónimo conserva su valor;
  * `explain("queryPlanner"|"executionStats")`. El explain ejecutado requiere
    un indice listo y separa matches, hits retornados, candidatos y scans. La
    traza canonica declara estado, fases, dominio, exactitud, origen y
    disponibilidad; `collectorDocumentCount` y `pipelineOutputCount` no se
    confunden con `collectorCount`. Todas las metricas estan representadas,
    aunque su estado sea `unavailable`; los contadores planos son aliases 4.x.
* La provenance de Search vive fuera del documento BSON en
  `RuntimeDocumentState`. Proyecciones, stages estructurales y writeback aplican
  reglas explicitas; el namespace privado con NUL queda limitado al adapter SPI
  v1 deprecado y nunca se persiste.
* El planner Search compila efectos semanticos, dominio de stage, reglas,
  rechazos y ownership una vez. Ejecucion y `explain()` consumen ese mismo
  plan, y la suite compara resultados, collectors, errores, writeback y eventos
  con un oraculo interno reproducible sin optimizaciones en Memory/SQLite y
  sync/async.
* Los informes de `mongoeco.conformance` usan el schema estable
  `mongoeco-conformance-report/v1` y estados `passed`, `failed`, `error` y
  `not-applicable`. El JSON Schema Draft 2020-12 se obtiene mediante
  `conformance_report_schema()` y evoluciona de forma aditiva dentro de v1; un
  cambio incompatible requiere otro `schemaVersion`. El constructor 4.5 con
  `passed=` sigue aceptado.
* Wheel y sdist incluyen `py.typed`. La garantia PEP 561 cubre las superficies
  publicas documentadas de clientes, SPI v2, Search y conformidad; no convierte
  modulos internos o privados en API estable.
* `mongoeco.compat.deprecation_entries()` y `deprecation_catalog()` son la
  fuente versionada de retiradas previstas. `decision-pending` significa que no
  existe aun una deprecacion contractual.
* `public_api_manifest()` separa compatibilidad Python de compatibilidad de
  datos. `scripts/update_public_api_manifest.py --check` detecta deltas de
  exports, firmas, defaults, tipos, async, schemas y recursos. La fachada
  `ObjectId` mantiene el mismo contrato con o sin PyMongo mediante el protocolo
  estructural `ObjectIdLike`; una dependencia opcional no crea otro perfil de
  API publica.
* La fixture `tests/fixtures/sqlite/mongoeco-4.5.0-bridge.sqlite` fue generada
  con el wheel oficial 4.5.0 de SHA-256
  `f168ab9f4172abbf1a7e35f8996c3e01463a26557b213028c83ef64d102a2fd3`.
  Abrirla con versiones posteriores prueba BSON, indices, Search, outbox y
  checkpoints; no implica que una ruptura de API Python sea compatible. Si la
  apertura rechaza un schema futuro o falla durante la inicializacion, todas
  las conexiones parciales se cierran y el engine permanece desconectado.
* La CLI `python -m mongoeco.conformance` usa el runner publico, valida el mismo
  schema y reserva stdout para el informe y stderr para diagnosticos.
* los mappings locales de `$search` cubren ya una familia más rica de campos:
  `string`, `autocomplete`, `token`, `number`, `date`, `boolean`,
  `objectId`, `uuid`, `document` y `embeddedDocuments`; los tipos textuales
  siguen siendo `string`, `autocomplete` y `token`, el subset escalar se usa
  para filtros y matching escalar honesto, `document` deja declarar objetos
  anidados explícitos como `metadata.topic`, y tanto `document` como
  `embeddedDocuments` admiten ya búsquedas por path padre estructurado
  (`metadata`, `contributors`) que se resuelven contra sus leafs textuales
  mapeados en `text`, `phrase`, `autocomplete`, `wildcard` y `regex`, y
  contra leafs mapeados en `exists`; `explain()` publica ya los
  `resolvedLeafPaths` de esa resolución; además `embeddedDocuments` deja declarar arrays de documentos
  anidados con paths explícitos como `contributors.name`,
  `contributors.verified` o `contributors.impact`.
* cuando una pipeline deja un `skip/limit` seguro tras `$search`, el runtime
  local puede usar ese `top-k` para limitar candidatos y materialización sin
  cambiar el contrato observable.
* cuando despues de `$search` hay una pipeline `prefix-monotonic` con filtros
  por documento y una ventana finita, el runtime puede expandir `top-k` de
  forma iterativa sin perder exactitud; `explain()` lo expone mediante
  `searchTopKStrategy`.
* esa expansion iterativa usa crecimiento adaptativo por tasa de retencion
  observada (`searchTopKGrowthStrategy`), no una heuristica fija opaca.
* cuando el tramo posterior a `$search` empieza por `$match`, el runtime puede
  usar ese filtro como `downstreamFilterPrefilter` conservador antes del ranking
  final, con residual MQL cuando no sea exacto; no se promete lo mismo para filtros colocados despues de stages que
  transformen documentos.
* en SQLite, un `$match` simple sobre paths textuales realmente indexados puede
  volverse candidateable dentro de `compoundPrefilter.downstreamFilter`, no solo
  un filtro documental posterior.
* si ese `$match` simple implica exactamente una clausula textual del
  `compound`, `explain()` lo deja visible como `downstreamRefinement` sobre esa
  clausula y el runtime usa ese refinamiento para estrechar candidatos.
* cuando todas las clausulas `should` candidateables de un `compound` permiten
  calcular score exacto desde FTS, SQLite puede podar por tiers exactos de
  `matchedShould` + `shouldScore` antes de cargar documentos completos; esa
  poda aparece en `topKPrefilter.strategy`.
* antes de ese score exacto, SQLite puede recortar primero por tiers de
  `matchedShould`; `topKPrefilter` deja visible ese paso con
  `candidateCountBeforePartialRanking`, `candidateCountAfterPartialRanking` y
  `partialRanking.strategy`.
* `compoundPrefilter` deja visible la clase de cada clausula
  (`candidateable-exact`, `candidateable-ranking`, `post-match-only`) y
  `topKPrefilter.cutoffTier` expone el tier usado para el corte.
* cuando el ranking final de un `compound` puede reconstruirse exactamente
  desde las entradas materializadas de FTS, SQLite lo deja visible como
  `rankingSource="fts-materialized-entries"` y evita cargar todos los
  documentos candidatos antes del corte final.
* tanto `compoundPrefilter.downstreamFilter` como `vectorFilterPrefilter`
  admiten ya booleanos locales conservadores:
  - `$and` puede aprovechar la parte soportada aunque siga quedando resto no
    candidateable;
  - `$or` solo se vuelve candidateable si todas sus ramas lo son.
* en `vectorSearch` con `filter`, SQLite declara ya
  `candidateExpansionStrategy="adaptive-retention"` en `explain()` para dejar
  visible que la expansion ANN posterior al filtro ya no usa una heuristica
  fija.
* `vectorSearch` deja visible en `explain()` la `similarity` efectiva del
  indice, los candidatos realmente pedidos/evaluados (`candidatesRequested` /
  `candidatesEvaluated`) y `exactFallbackReason` cuando la ruta ANN degradada
  tiene que caer al baseline exacto.
* para filtros simples (`eq`, `$in`, `$exists`, `range`) sobre paths escalares
  ya vistos por el backend vectorial materializado, `vectorSearch` puede
  aplicar tambien `vectorFilterPrefilter` antes del ranking ANN/documental; si
  el subconjunto es exacto, `filterMode` pasa a `candidate-prefilter`.
  Esta optimizacion se limita al `filter` interno del stage: un `$match`
  posterior permanece despues del top-k y `explain()` no lo anuncia como
  prefilter.
* `MemoryEngine` tambien materializa ya un subset local para `vectorSearch` y
  deja visible en `explain()` tanto `vectorFilterPrefilter` como
  `documentsScannedAfterPrefilter`; cuando queda filtro documental residual,
  `vectorFilterResidual` deja visible si ese resto viene de clausulas no
  candidateables o de un prefilter no exacto, sin cambiar la shape publica del
  stage.
* la proyeccion avanzada de `find` cubre ya el subconjunto diario mas util
  (`$slice`, `$elemMatch`, proyeccion posicional y `$meta: "textScore"`);
* `$collStats` existe tanto como comando administrativo como stage de
  agregacion local de introspeccion;
* los indices `hidden` existen como opcion local honesta: se listan y se
  preservan en metadata, pero el planner no los usa ni acepta `hint` contra
  ellos.
* la elegibilidad de indices parciales se decide de forma conservadora con
  igualdad y orden BSON; valores Python parecidos pero BSON-distintos, como
  `True` y `1`, no permiten inferir una implicacion insegura. Una collation en
  el indice parcial exige la misma collation efectiva en la operacion, incluida
  la seleccion explicita mediante `hint`;
* los indices de igualdad de Memory canonizan la familia numerica con semantica
  BSON, sin confundir booleanos con numeros. SQLite compara los valores JSON
  originales cuando puede conservar su semántica numérica; las claves auxiliares
  de texto decimal aproximado no se usan como igualdad u orden numérico exactos.
  Los operandos y campos con números BSON etiquetados (Decimal128/Int64), también
  dentro de arrays, delegan en el comparador común de Python. Se mantiene el
  formato de almacenamiento y se verifican archivos creados con 4.11.0.

## 2. Configuración explícita recomendada

La forma más estable y reproducible es fijar ambos ejes explícitamente:

```python
from mongoeco import AsyncMongoClient

client = AsyncMongoClient(
    mongodb_dialect="7.0",
    pymongo_profile="4.9",
)
```

También puedes usar los objetos oficiales:

```python
from mongoeco import AsyncMongoClient, MongoDialect70, PyMongoProfile411

client = AsyncMongoClient(
    mongodb_dialect=MongoDialect70(),
    pymongo_profile=PyMongoProfile411(),
)
```

La misma idea se aplica a ambos ejes: `mongoeco` resuelve y conserva metadata
de la decisión tomada.

## 3. Dialectos MongoDB disponibles

Hoy el catálogo oficial incluye:

* `7.0`
* `8.0`
* `9.0`

Regla práctica:

* `7.0` es la baseline de desarrollo
* `8.0` se trata como compatibilidad adicional con deltas explícitos
* `9.0` conserva ese subset y aplica las diferencias verificadas descritas
  en [la guía de soporte 9.0/4.18](docs/mongodb9-pymongo418.md)
* la selección del dialecto es explícita; `mongoeco` no autodetecta servidor en el flujo normal
* no existe catálogo oficial para versiones anteriores a `7.0`

## 3.1 Resolución del dialecto MongoDB

La API pública ya expone una resolución estructurada equivalente a la de
`pymongo_profile`:

```python
from mongoeco import resolve_mongodb_dialect_resolution

resolution = resolve_mongodb_dialect_resolution("8.0")

print(resolution.resolved_dialect.key)
print(resolution.resolution_mode)
```

Campos disponibles:

* `requested`
* `detected_server_version`
* `resolved_dialect`
* `resolution_mode`

Modos posibles hoy:

* `default`
* `explicit-alias`
* `explicit-instance`

## 4. Perfiles PyMongo disponibles

Hoy el catálogo oficial incluye:

* `4.9`
* `4.11`
* `4.13`
* `4.17`
* `4.18`
* `4.19` (desde 4.10.0; no incluido en 4.9.1)
* `4.20`

Regla práctica:

* `4.9` es la baseline de API pública
* `4.11` activa el primer delta real: `update_one(sort=...)`
* `4.13` queda disponible como perfil posterior compatible
* `4.17` queda disponible como perfil posterior compatible
* `4.18` rechaza con `ConfigurationError` los argumentos reservados
  `aggregate` y `pipeline` reenviados como opciones de agregación, también en
  `aggregate_raw_batches` y helpers de índices Search. Un argumento Python
  duplicado conserva `TypeError`.
* `4.19` hereda 4.18 y añade `srv_host_validator` con resolución pública,
  sufijos privados y rechazo de percent-encoding en hostnames. La
  [guía 4.19](docs/pymongo419.md) documenta validación y límites.
* `4.20` conserva las capacidades de `4.19` y usa `TypeError` para valores
  rechazados de `return_document` en las operaciones de actualización y
  reemplazo con devolución de documento. Se puede seleccionar
  con `pymongo_profile="4.20"` o importar `PyMongoProfile420` y
  `PYMONGO_PROFILE_420` de `mongoeco.compat`. La selección del dialecto de
  MongoDB es independiente. El cifrado del driver queda fuera del soporte.
* no existe catálogo oficial para perfiles anteriores a `4.9`

## 5. Autodetección de PyMongo instalada

Puedes pedir a `mongoeco` que resuelva el perfil según la versión instalada del
paquete `pymongo`.

### Modo flexible

```python
from mongoeco import MongoClient

client = MongoClient(pymongo_profile="auto-installed")
```

Política:

* si la versión instalada coincide con un perfil conocido, usa ese perfil
* si aparece una minor nueva dentro de la misma major conocida, cae al último
  perfil compatible de esa major
* si aparece una major nueva no registrada, falla

Ejemplos actuales:

* `4.8.x` -> error explícito
* `4.10.x` -> `4.9`
* `4.12.x` -> `4.11`
* `4.14.x` -> `4.13`
* `4.20.x` -> `4.20` en ambos modos de autodetección
* `4.21.x` -> `4.20` en modo flexible y rechazo en modo estricto
* `5.x` -> error explícito

### Modo estricto

```python
from mongoeco import MongoClient

client = MongoClient(pymongo_profile="strict-auto-installed")
```

Política:

* solo acepta versiones instaladas que encajen exactamente en un perfil
  registrado
* si aparece una minor nueva todavía no modelada, falla

Este modo es el recomendable para CI o validación contractual estricta.

## 6. Inspeccionar la resolución aplicada

Si quieres conocer exactamente qué política se ha aplicado, usa la API pública
de resolución:

```python
from mongoeco import resolve_pymongo_profile_resolution

resolution = resolve_pymongo_profile_resolution("auto-installed")

print(resolution.installed_version)
print(resolution.resolved_profile.key)
print(resolution.resolution_mode)
```

Campos disponibles:

* `requested`
* `installed_version`
* `resolved_profile`
* `resolution_mode`

Modos posibles hoy:

* `default`
* `explicit-alias`
* `explicit-instance`
* `auto-exact`
* `auto-compatible-minor-fallback`

También puedes inspeccionar la resolución ya aplicada en el cliente:

```python
from mongoeco import MongoClient

client = MongoClient(pymongo_profile="auto-installed")

print(client.pymongo_profile.key)
print(client.pymongo_profile_resolution.installed_version)
print(client.pymongo_profile_resolution.resolution_mode)
```

Y de forma simétrica para el dialecto:

```python
from mongoeco import MongoClient

client = MongoClient(mongodb_dialect="8.0")

print(client.mongodb_dialect.key)
print(client.mongodb_dialect_resolution.resolution_mode)
```

## 7. Recomendación operativa

Para trabajo diario:

* `mongodb_dialect="7.0"`
* `pymongo_profile="auto-installed"`

Para CI y suites de compatibilidad:

* `mongodb_dialect` fijado explícitamente
* `pymongo_profile` fijado explícitamente, o `strict-auto-installed`

## 7.1 Surface administrativa local actual

Para un runtime embebido/local, la surface administrativa ya cubre:

* introspección y estado local: `buildInfo`, `hello`, `serverStatus`,
  `connectionStatus`, `hostInfo`, `getCmdLineOpts`, `whatsmyuri`,
  `listCommands`, `currentOp`, `killOp`, `profile`;
* namespace e índices: `listCollections`, `listDatabases`, `create`, `drop`,
  `renameCollection`, `dropDatabase`, `listIndexes`, `createIndexes`,
  `dropIndexes`;
* lectura/escritura administrativa: `find`, `aggregate`, `count`, `distinct`,
  `insert`, `update`, `delete`, `findAndModify`;
* validación y observabilidad: `collStats`, `dbStats`, `dbHash`, `validate`,
  `explain`.

Límites conscientes:

* no hay administración distribuida de cluster, réplica o sharding;
* no hay `usersInfo`/`createUser`/`dropUser` completos;
* `killOp` solo cancela operaciones locales registradas como cancelables;
* el wire passthrough replica esta misma surface local, no una surface de
  servidor completa.

## 7.2 Subset geoespacial local actual

El runtime local soporta ya un subset geoespacial explícito y limitado:

* datos geoespaciales:
  * `Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString`,
    `MultiPolygon` y `GeometryCollection`;
  * pares legacy `[x, y]` para puntos;
* queries:
  * `$geoWithin` con `Polygon`, `MultiPolygon` y legacy `$box`;
  * `$geoIntersects` entre cualquier geometría soportada del subset local;
  * `$near` y `$nearSphere` con query point-only y distancia mínima planar
    contra la geometría almacenada;
* agregación:
  * `$geoNear` con `near`, `distanceField`, `key`, `query`, `minDistance`,
    `maxDistance` e `includeLocs` dentro del subset local.

Límites conscientes:

* `SQLiteEngine` ejecuta este subset con fallback Python explícito, no con
  pushdown SQL;
* `$nearSphere` conserva semántica local de distancia plana, no geodesia
  completa;
* la presencia de índices `2d`/`2dsphere` no implica todavía un planner
  geoespacial especializado.

**Unidades y orden.** Memory y SQLite miden la distancia euclídea en las
unidades de las coordenadas. Con origen GeoJSON `[0, 0]`, los puntos
`[0.001, 0]` y `[9, 0]` están a 0,001 y 9 unidades locales.
`$nearSphere` con `$maxDistance: 500` incluye ambos. En MongoDB con índice
`2dsphere`, el mismo límite GeoJSON son 500 metros. Solo entra el primero,
a unos 111,32 metros. El plano local tampoco conecta las longitudes a ambos
lados del antimeridiano.

En MongoEco, `find` con `$near` o `$nearSphere` filtra por distancia y carece
de garantía de orden de proximidad. Para devolver primero los más cercanos en
el plano local, se puede usar `$geoNear` con `key` y `distanceField`.
`spherical` y `distanceMultiplier` quedan fuera de las opciones locales
admitidas. En MongoDB, `$geoNear` con coordenadas legacy y búsqueda esférica
puede expresar las distancias en radianes. Una aplicación que dependa de
metros, radianes u orden geodésico debe contrastar esa consulta en MongoDB.

## 7.3 Subset local actual de `$text` clasico

El runtime local soporta ya un subset explícito y limitado de `$text`:

* queries:
  * filtro top-level `{ "$text": { "$search": "..." } }`;
  * tokenizacion local por minusculas, separacion por espacios o puntuacion y
    plegado diacritico basico;
* indices:
  * un unico indice `text` de un solo campo por coleccion para el camino
    clasico local;
* score:
  * materializacion local de `textScore`;
  * proyeccion `{campo: {"$meta": "textScore"}}`;
  * ordenacion por `textScore`.

Límites conscientes:

* `caseSensitive=true` y `diacriticSensitive=true` quedan fuera del subset
  soportado;
* no hay stemming, idioma, weights ni planner full-text especializado;
* `SQLiteEngine` ejecuta el subset clasico como fallback Python explicito y lo
  deja visible en `explain()`.

## 7.4 Subset local actual de `vectorSearch`

`vectorSearch` forma ya parte del runtime embebido como búsqueda vectorial local
con baseline exacta y backend ANN:

* similitudes:
  * `cosine`
  * `dotProduct`
  * `euclidean`
* surface:
  * `filter` opcional reutilizando `QueryEngine`;
  * `minScore` opcional como corte local explícito por score;
  * proyeccion `{campo: {"$meta": "vectorSearchScore"}}` sobre resultados de
    `$vectorSearch`;
  * `explain` con backend, modo, similitud, escaneo, candidatos evaluados,
    corte `minScore`, vectores válidos/inválidos y razones de degradación.
* backend:
  * `MemoryEngine` mantiene baseline exacta para semántica y contraste;
  * `SQLiteEngine` usa `usearch` como backend ANN local cuando el índice
    vectorial está materializado.

Límites conscientes:

* no hay servicio remoto Atlas-like, ANN distribuido ni embeddings
  automáticos;
* `filter` sigue siendo post-candidate, con ampliación adaptativa de
  candidatos antes de degradar a exacto;
* si el filtro degrada demasiado el resultado, `explain()` deja visible la
  degradación a exacto.

## 7.5 Subset local actual de `$search`

El runtime local soporta ya un subset explícito de `$search`:

* operadores:
  * `text`
  * `phrase` (con `slop` local opcional)
  * `autocomplete`
  * `wildcard`
  * `regex`
  * `exists`
  * `in`
  * `equals`
  * `range`
  * `near`
  * `compound`
* surface observable:
  * `explain()` con `queryOperator`, paths y backend real;
  * `SearchIndexDocument.capabilities` alineado con el runtime real;
  * `SQLiteEngine` usando FTS5 cuando la traducción es defendible y fallback
    Python cuando no lo es.

Límites conscientes:

* `$searchMeta`, count, facets y highlight siguen el contrato local
  `search-v1`, no el contrato completo de Atlas Search;
* SQLite solo baja collectors a SQL cuando demuestra exactitud sobre mappings
  textuales explicitos; en el resto usa el acumulador semantico compartido;
* `wildcard` sigue siendo matching local `fnmatch` y no sintaxis Atlas Search
  completa;
* `regex` entra como matching Python local sobre entradas materializadas, ahora
  con flags `i` / `m` / `s`, pero sin semántica Atlas Search avanzada completa;
* `autocomplete` es local y basado en prefijos de tokens, ahora con
  `tokenOrder`, pero no en analyzer avanzado;
* `in`, `equals` y `range` entran como operadores locales sobre paths escalares,
  con matching exacto/por rango y backend Python explícito cuando no hay una
  traducción materializada defendible;
* `near` entra como subset local para valores numericos y fecha/datetime,
  con `path`, `origin` y `pivot`, y ordena por cercania local sin pretender
  scoring Atlas Search completo;
* `compound` se limita a combinar el subset local soportado
  (`text`/`phrase`/`autocomplete`/`wildcard`/`regex`/`exists`/`in`/`equals`/`range`/`near`)
  con `must`, `should`, `filter`, `mustNot` y `minimumShouldMatch`;
* `explain()` publica ya `pathSummary` consistente tambien para `in`,
  `equals`, `range` y `near`, incluyendo `resolvedLeafPaths` cuando la query
  se apoya sobre mappings escalares conocidos;
* `phrase` acepta `slop` entero no negativo como subset local explícito; con
  `slop=0` conserva la frase exacta, y con `slop>0` permite tokens
  intermedios extra entre términos manteniendo orden;
* `SQLiteEngine` usa FTS5 directo para `text`, `phrase` con `slop=0` y
  `autocomplete`, y
  usa el backend materializado como prefilter de candidatos para `wildcard`,
  y parte de `compound` antes del matching Python exacto; `exists` conserva
  evaluación documental cuando los postings no demuestran presencia. `in`,
  `equals` y `range` siguen entrando como operadores locales honestos sobre el runtime
  Python cuando no hay una traducción candidateable defendible; cuando
  `phrase.slop > 0`, SQLite puede usar FTS5 como prefilter candidato, pero la
  validación exacta final sigue siendo local y visible en `explain()`;
* `$vectorSearch` debe seguir siendo el primer stage;
* la semantica sigue siendo local, no de cluster o servicio remoto.

## 8. Modo de planning

La compatibilidad semántica y la compatibilidad de API no sustituyen al modo de
planning.

`mongoeco` expone dos políticas:

* `PlanningMode.STRICT`
  * es la baseline recomendada
  * falla en compilación cuando el shape recibido no es ejecutable de forma
    coherente
* `PlanningMode.RELAXED`
  * conserva metadata de la operación y deja visibles `planning_issues`
  * no convierte documentos inválidos o no soportados en no-ops silenciosos
  * es útil para explain, tooling y superficies que prefieren degradación
    explícita frente a error inmediato

## 8.1 Regla de endurecimiento para nueva superficie pública

Cuando se amplía compatibilidad o se añade una feature nueva, el criterio de
aceptación no es solo que el caso feliz funcione en una ruta concreta.

La regla operativa del proyecto pasa a ser:

* si la feature existe en API async y sync, ambas rutas deben quedar cubiertas
  por tests de parity o por regresiones equivalentes
* si la semántica se promete igual para `MemoryEngine` y `SQLiteEngine`, debe
  añadirse cobertura cruzada entre engines
* si una feature depende de reconstruir fachadas (`with_options()`,
  `database`, `get_collection()`, `rename()`), los tests deben fijar también
  la preservación de opciones heredadas y metadata runtime
* cuando la degradación sea parte del contrato (`planning_issues`, errores
  públicos, gaps explícitos de implementación), el shape observable debe quedar
  fijado en tests en lugar de dejarlo implícito

## 9. Alcance actual de collation

La implementación actual no intenta exponer toda la superficie de collation de
MongoDB.

Hoy el contrato soportado y testeado es:

* locales `simple` y `en`
* `strength` `1`, `2` y `3`
* `numericOrdering` y `caseLevel` para `locale=en`
* `simple` se mantiene como comparador BSON/Python base sin tailoring extra

La collation efectiva sigue la opción de operación, el default de colección y,
si ninguno existe, `simple`. En consultas y agregaciones, un documento de
collation vacío hereda el default; `{"locale": "simple"}` lo sustituye. Los
índices rechazan una collation vacía. Esta resolución se conserva en subpipelines,
selección de escrituras, validadores e índices nuevos, y al reabrir SQLite.
Las opciones desconocidas y la falta de `locale` en un documento no vacío se
rechazan. `caseFirst` queda fuera del subconjunto local y se rechaza de forma
explícita; su presencia no se ignora aunque haya un backend Unicode instalado.

Para collation Unicode:

* `PyICU` se mantiene como dependencia opcional por contrato
* `mongoeco` prefiere `PyICU` cuando está disponible
* si `PyICU` no está instalado, usa `pyuca` como backend runtime de base
* ambas rutas quedan cubiertas por tests, pero pueden existir diferencias
  menores en tailoring avanzado fuera de este subconjunto soportado

Matriz práctica de capacidades:

* backend `icu`
  * soporta el subconjunto básico anterior
  * soporta también `backwards`, `alternate`, `maxVariable` y
    `normalization`
* backend `pyuca`
  * soporta Unicode collation básica
  * no soporta tailoring avanzado compatible con ICU
  * si el usuario pide `backwards`, `alternate`, `maxVariable` o
    `normalization`, `mongoeco` falla explícitamente
* sin backend Unicode
  * solo `simple`

Los change streams locales mantienen además un historial en memoria acotado.
Sus cursores admiten iteración y context manager sync/async. Tras el cierre,
`try_next()` devuelve `None`; `next()` termina con `StopIteration` en sync y
`StopAsyncIteration` en async. El cierre async tiene efecto inmediato para
los callers existentes y también admite `await cursor.close()`. Cancelar una
lectura pendiente propaga la cancelación y cierra el cursor, liberando sus
recursos. Sin `max_await_time_ms`, la espera de `try_next()` usa un timeout de
un segundo; un resultado vacío mantiene vivo el stream salvo invalidación.

La apertura sync y `await watch()` async evalúan la primera respuesta, incluido
el backlog al reanudar. Sus errores pueden aparecer al abrir. Las filas ya
admitidas conservan su imagen hasta ser leídas; los errores en esa misma
respuesta impiden entregarla. El límite inicial es de 101 documentos; getMore
usa su presupuesto BSON, incluida la reserva del token de reanudación.
`full_document=None` usa default y `max_await_time_ms=0` no espera. Las opciones
negativas o booleanas pueden dejar consumir la primera respuesta y fallar al
pedir getMore, según la fase observada con PyMongo.

Una invalidación filtrada en una primera tanda vacía tiene un caso distinto:
PyMongo 4.19 puede lanzar código 260 en la lectura y conservar `alive=True`.
El cursor local conserva ese comportamiento; no se aplica indiscriminadamente
la regla de cierre del invalidate recibido durante una lectura posterior.

Las imágenes capturadas para `whenAvailable`/`required` sobreviven al drop,
rename o recreación del namespace mientras estén retenidas localmente.
`updateLookup` consulta el namespace al consumir: tras drop/recreación puede
devolver el documento nuevo. La reanudación con `start_after` de invalidate
conserva también los eventos pendientes de la recreación. Estas interacciones
están contrastadas por ámbito colección/base/cliente; no añaden watch wire ni
semántica distribuida al subset local.

`resume_token` devuelve una copia independiente del checkpoint local. Los
filtros pueden avanzar ese checkpoint aunque no entreguen documentos; nunca
avanza por encima de cambios pendientes de leer. Tras una invalidación,
`start_after` permite continuar y `resume_after` la rechaza. Los tokens
pertenecen al backend local; `start_at_operation_time` usa su reloj entero.

El tamaño de esa retención es configurable desde cliente y determina hasta qué
token o `startAtOperationTime` se puede reanudar sin error.

Ese historial retenido puede persistirse opcionalmente a un journal local
mediante `change_stream_journal_path`. Cuando se configura, los cursores
pueden reanudar desde `resume_after` o `start_after` incluso tras recrear el
cliente o la colección dentro del mismo entorno local, siempre dentro de la
ventana retenida.

La persistencia local usa además un journal incremental con compactación sobre
snapshot retenido, para no reescribir el historial completo en cada evento.
Cada entrada incremental incluye checksum de integridad, el reload tolera una
cola truncada si la última escritura quedó a medias y el usuario puede endurecer
la persistencia con:

* `change_stream_journal_fsync=True`
* `change_stream_journal_max_bytes=<limite>`

Si una escritura ya confirmada no puede publicarse en ese journal, el hub
persiste un marcador de degradacion junto al journal. El estado sobrevive a la
recreacion del cliente y bloquea consumo y reanudacion hasta que el operador
resuelva la causa y reconstruya una continuidad verificable; no se avanza el
resume token en memoria ni se presenta una historia incompleta como reanudable.

Cuando no existe ningun watcher activo y no hay journal persistente, las
escrituras locales pueden omitir la materializacion del evento de change stream
para no pagar el coste de preseleccion, relectura y `deepcopy()` de documentos.
Esa omision no es silenciosa para la reanudacion: el hub registra un gap de
historial y cualquier `resume_after`, `start_after` o `startAtOperationTime`
anterior al gap falla con el error publico de token no disponible. Si hay al
menos un watcher activo, o si el journal esta habilitado, los eventos siguen
materializandose y reteniendose como antes.

El consumo activo también detecta los huecos. Una posición posterior al hueco
permite continuar sin atravesarlo; el journal conserva esa coordenada aunque
no se haya escrito un evento después. La reapertura reconstruye los huecos
desde las coordenadas retenidas sin cambiar el formato del archivo.

Además, cliente, base de datos y colección exponen `change_stream_state()`
para inspeccionar en runtime:

* offsets retenidos
* estado del snapshot y del log incremental
* bytes/entradas pendientes desde la última compactación
* número de compactaciones realizadas

Cliente, base de datos y colección exponen además
`change_stream_backend_info()`, que deja explícito si el backend actual es:

* local o distribuido
* persistente o solo en memoria
* reanudable entre recreaciones de cliente/proceso
* acotado por ventana de retención

La API runtime expone también la política de collation en
`mongoeco.collation_backend_info()`, que devuelve:

* `selected_backend`
* `available_backends`
* `unicode_available`
* `advanced_options_available`

Y `mongoeco.collation_capabilities_info()`, que devuelve:

* `supported_locales`
* `supported_strengths`
* `supports_case_level`
* `supports_numeric_ordering`
* `optional_icu_backend`
* `fallback_backend`
* `advanced_options_require_icu`

## 10. Topología local y discovery

La capa driver no implementa SDAM completo, pero ya no trata un seed único
normal como topología `single` definitiva salvo que el usuario pida
`directConnection=true`.

Contrato actual:

* `directConnection=true`
  * arranca como `single`
* `replicaSet=...`
  * arranca como `replicaSet` provisional
* seed único sin `directConnection`
  * arranca como `unknown`
  * la selección usa el seed como candidato provisional
  * `refresh_topology()` usa `hello` para converger a `standalone`,
    `replicaSet` o `sharded`
* en `replicaSet`, `refresh_topology()` descubre ya miembros adicionales desde
  `hosts`, `passives` y `arbiters`, y marca la topología como incompatible si
  aparecen familias mezcladas o `setName` conflictivos
* el monitor usa también `primary` y `me` para discovery adicional, clasifica
  `arbiterOnly` como miembro explícito del replica set y evita degradar el
  estado local cuando llega un `hello` con `topologyVersion` más viejo
* cada `ServerDescription` mantiene además un estado de salud local
  (`unknown`, `healthy`, `recovering`, `degraded`, `unreachable`) y contadores
  de fallos consecutivos para observabilidad y ordenación de candidatos
* los fallos reales de red en transporte wire (`connect`, `drain`, `read`) se
  normalizan a `ConnectionFailure`, de modo que los retryable reads/writes ya
  no dependen solo de labels devueltos por el servidor

La API runtime expone este contrato en `mongoeco.sdam_capabilities_info()` y
en `client.sdam_capabilities()`, para que el proceso pueda distinguir entre:

* soporte de discovery por `hello`
* awareness de `topologyVersion`
* tracking de salud por server
* awareness de metadatos de elección
* ausencia deliberada de SDAM completo y `hello` long-polling

En el perfil `4.18`, la resolución SRV normal utiliza la API pública
`pymongo.uri_parser.parse_uri`, incluyendo la validación de dominios,
`srvAllowedHostsSuffix` y opciones TXT. Requiere PyMongo 4.18 o posterior.
Los resolvers inyectados siguen sirviendo para simulación local; se rechaza
`srvAllowedHostsSuffix` con ellos porque no garantizan la validación oficial.

Los eventos del driver comparten un `operation_id` por ejecución lógica,
incluidos sus retries; cada intento tiene un `request_id` distinto. Invocar de
nuevo el mismo plan crea otra identidad lógica. La telemetría conserva ambos
IDs en eventos y spans, sin convertirlos en etiquetas de métricas. Cancelar
un envío termina su evento una vez y descarta la conexión adquirida.

## 11. Verificación contractual contra PyMongo real

La ampliación de superficie pública no debe decidirse por memoria ni por lectura
aislada de firmas.

El repositorio incluye un arnés repetible:

* [scripts/run_pymongo_profile_matrix.py](scripts/run_pymongo_profile_matrix.py)
* [tests/fixtures/pymongo_profile_matrix.json](tests/fixtures/pymongo_profile_matrix.json)

Uso recomendado:

```bash
python3 scripts/run_pymongo_profile_matrix.py
```

El script crea entornos aislados para `PyMongo 4.9.2`, `4.11.3`, `4.13.2`,
`4.17.0`, `4.18.2`, `4.19.0` y `4.20.2`, ejecuta
una sonda de aceptación de parámetros reales y devuelve un JSON con los
resultados.

Un timeout de selección solo demuestra que el argumento pasó la validación
local del driver; no acredita ejecución en el servidor. `ConfigurationError`
es rechazo y cualquier resultado indeterminado impide clasificarlo como
aceptación.

El JSON versionado en `tests/fixtures/` actúa como snapshot contractual del
último contraste validado y debe actualizarse cuando cambie la matriz real.

Regla de mantenimiento:

* cualquier parámetro nuevo en la API pública debe contrastarse primero con este
  arnés
* solo se añade un hook nuevo a `PyMongoProfile` cuando la matriz real detecta
  un delta observable entre perfiles

Matriz ya verificada:

* baseline común en `4.9/4.11/4.13`:
  * `hint`, `comment` y `let` en `update_*`, `replace_one`, `delete_*`
  * `comment` y `let` en `bulk_write`

## 12. Superficie aceptada frente a semántica efectiva

No toda opción aceptada por la API pública tiene ya un efecto real en los
engines locales.

El proyecto distingue ahora entre:

* `effective`
  * la opción ya participa en la semántica observable
* `accepted-noop`
  * la opción se acepta y valida por compatibilidad, pero todavía no cambia el
    comportamiento real del motor

API pública disponible:

```python
from mongoeco import (
    OPERATION_OPTION_SUPPORT,
    OptionSupportStatus,
    get_operation_option_support,
    is_operation_option_effective,
)

support = get_operation_option_support("aggregate", "let")
assert support is not None
assert support.status is OptionSupportStatus.EFFECTIVE

assert is_operation_option_effective("find", "hint")
```

Casos relevantes hoy:

* `aggregate(let=...)` -> `effective`
* `find(hint=...)` -> `effective`
* `find(comment=...)` -> `effective`
* `find(max_time_ms=...)` -> `effective`
* `find(batch_size=...)` -> `effective` con batching local del cursor
* `aggregate(batch_size=...)` -> `effective` en pipelines streamables; stages globales siguen materializando completo
* `update_one(let=...)` -> `effective` cuando el filtro usa `$expr`
* `replace_one(let=...)` -> `effective` cuando el filtro usa `$expr`
* `bulk_write(comment=...)` -> `effective`
* `bulk_write(let=...)` -> `effective` cuando las operaciones usan filtros con `$expr`

## 12.1 Superficie de comandos de base de datos

Ademas de la matriz de opciones de la API publica estilo coleccion,
`mongoeco` declara ya una matriz separada para comandos crudos de
`database.command(...)` y para la misma surface expuesta via proxy `wire`.

La diferencia importante es esta:

* `database_commands`
  * declara el inventario de comandos soportados, su familia administrativa y
    si forman parte tambien de la surface wire local, y si tienen
    superficie `explain` declarada
  * en `listCommands`, esa metadata se expone tambien en runtime como
    `adminFamily`, `supportsWire`, `supportsExplain` y `note`
* `operation_options`
  * usa nombres de opciones de la API Python publica (`max_time_ms`,
    `batch_size`, `allow_disk_use`, ...)
* `database_command_options`
  * usa nombres crudos del documento de comando (`maxTimeMS`, `batchSize`,
    `allowDiskUse`, `authorizedCollections`, ...)

Casos relevantes ya declarados:

* `database_commands.find` -> familia `admin_read`, `supports_wire=True`
* `database_commands.dbHash` -> familia `admin_introspection`, `supports_wire=True`
* `database_commands.findAndModify` -> familia `admin_find_and_modify`, `supports_wire=True`
* `database_commands.profile` -> familia `admin_control`, `supports_wire=True`
* `listCommands` expone `adminFamily`, `supportsWire` y `supportsExplain` por comando
* `find(maxTimeMS, batchSize, hint, comment, let)` -> `effective`
* `find(filter, projection, sort, skip, limit)` -> `effective`
* `aggregate(maxTimeMS, batchSize, hint, comment, allowDiskUse, let)` -> `effective`
* `findAndModify(arrayFilters, hint, maxTimeMS, let, comment, sort, bypassDocumentValidation)` -> `effective`
* `listCollections(filter, nameOnly, authorizedCollections)` -> `effective`
* `listDatabases(filter, nameOnly)` -> `effective`
* `count(query, skip, limit, hint, comment, maxTimeMS)` -> `effective`
* `distinct(query, hint, comment, maxTimeMS)` -> `effective`
* `connectionStatus(showPrivileges)` -> `effective`
* `dbHash(collections, comment)` -> `effective`
* `profile(slowms)` -> `effective`
* `createIndexes(comment, maxTimeMS)` -> `effective`
* `validate(scandata, full, background, comment)` -> `effective`
* `explain(find, aggregate, update, delete, count, distinct, findAndModify)` -> `effective`

Notas observables adicionales de runtime:

* `serverStatus.mongoeco` expone tambien `collation` y `sdam`, para hacer
  visible el backend de collation seleccionado y el subconjunto SDAM local
  soportado.
* `serverStatus.mongoeco.changeStreams` expone tambien el backend local y un
  resumen de estado del hub (`persistent`, `boundedHistory`, `retainedEvents`,
  `currentOffset`, `nextToken`), sin necesidad de consultar APIs auxiliares.
* `serverStatus.mongoeco` expone ademas `adminFamilies` y
  `explainableCommandCount`, para resumir la surface administrativa local desde
  la misma fuente de verdad que usa `listCommands` y el catálogo de compat.
* `serverStatus.mongoeco.engineRuntime` expone tambien diagnostico estructurado
  del engine activo (`planner`, `search`, `caches`), incluyendo en SQLite el
  resumen de modos de pushdown (`sql` / `hybrid` / `python`), disponibilidad
  de FTS5, numero de search indexes declarados/pendientes y tamano de caches
  de indices/colecciones.
* `serverStatus.opcounters` refleja ya actividad local real del runtime
  embebido (`insert`, `query`, `update`, `delete`, `getmore`, `command`) en
  lugar de quedar fijado a ceros.
* `validate` mantiene `warnings=[]` en el camino base, pero cuando se usan
  flags aceptados solo por compatibilidad (`scandata`, `full`, `background`)
  devuelve avisos explicitos en vez de silenciarlos.
* `validate` anade tambien warnings reales de TTL cuando detecta indices con
  `expireAfterSeconds` cuyos documentos actuales no contienen ningun valor
  fecha usable; esos documentos no expiraran bajo la semantica TTL local.
* `collStats.totalIndexSize` y `dbStats.indexSize` reflejan ya una medida local
  real del peso de metadata de indices, en lugar de quedar fijados a `0`.
* `listIndexes` expone ya `ns` por documento en la surface administrativa, y
  `explain` devuelve `collection` y `namespace` de forma uniforme para todas
  las rutas soportadas.
* `createIndexes` y `create_index()` aceptan ya `hidden` como metadata local
  explicita del indice, y los `hint` contra indices ocultos fallan de forma
  estable en lugar de ignorarse silenciosamente.
* Los indices `unique` se validan por namespace tambien cuando una ruta
  indexada atraviesa arrays. Entradas multikey repetidas dentro de un mismo
  documento se permiten, pero las que colisionan con otro documento fallan;
  un patron compuesto no puede aportar arrays paralelos desde mas de una ruta
  indexada.
* `explain` en SQLite materializa tambien un bloque `pushdown` para hacer
  visible si la ruta ejecuta SQL puro, plan hibrido o fallback Python, junto
  con fragmento SQL, numero de parametros, residual, collectors, ownership,
  `usesSqlRuntime`, `pythonSort` y `fallbackReason` cuando aplica. El value
  object rechaza SQL sin fragmento, residual sin plan o sort/window SQL antes
  de un residual Python.
  Cuando existe fallback del engine, `planning_issues` incorpora ya tambien un
  issue estructurado con `scope=\"engine\"`, para que tooling no dependa solo de
  interpretar `fallback_reason` como texto libre.
* `aggregate(...).explain()` expone ya tambien un bloque top-level `pushdown`
  con `mode`, `totalStages`, `pushedDownStages`, `remainingStages` y
  `streamingEligible`, para hacer visible cuanto de la pipeline se resolvio en
  la ruta de pushdown y cuanto queda en core.
* SQLite traduce ya tambien `$size` simple, `$mod` entero sobre campos
  escalares y un subconjunto seguro de `$regex` literal
  (`literal`, `^literal`, `literal$`, `^literal$`, `^literal.*`) a SQL en
  explain/ejecucion cuando la ruta no requiere fallback estructural. Si el
  campo contiene arrays o reales, o si el regex usa opciones/semantica mas
  amplia, la ruta sigue degradando a Python para preservar semantica BSON en
  vez de forzar un pushdown incorrecto.
* SQLite traduce ya tambien `$all` sobre arrays escalares simples y
  `$elemMatch` muy acotado sobre arrays escalares top-level cuando el predicado
  interno puede compilarse a una condicion SQL segura.
* Dentro de ese subconjunto, SQLite acepta tambien `$options: "i"` solo para
  patrones literales ASCII y fields que no contienen texto no ASCII, evitando
  prometer un `ignoreCase` Unicode que el backend SQL no pueda reproducir con
  fidelidad.
* Las comparaciones de rango (`$gt`, `$gte`, `$lt`, `$lte`) admiten ya tambien
  pushdown SQL en paths top-level que mezclan escalares y arrays, siempre que
  todos los escalares y elementos del array pertenezcan al mismo tipo
  comparable (`number`, `string` o `bool`).
* `find(...).explain()` en SQLite expone ya tambien `pushdown_hints` cuando una
  query cae a fallback por limites del engine, para señalar de forma
  estructurada que operador esta bloqueando el pushdown y cual seria la siguiente
  extension natural de esa familia. Esos hints ya clasifican no solo familias de
  operador como `$regex`, `$mod`, `$all` o `$elemMatch`, sino tambien bloqueos
  estructurales como `sort`, `collation`, `array-comparison` o
  `array-traversal`.
* `profile` expone ya tambien `namespaceVisible`, `trackedDatabases` y
  `visibleNamespaces`, ademas de `level` y `entryCount`.
* `listCommands` expone ya tambien `supportsComment` y `supportedOptions`, para
  que tooling local pueda descubrir desde runtime que opciones raw estan
  declaradas como soportadas por cada comando.
* Los explains de search exponen tambien detalles de lifecycle/backend
  (`backendAvailable`, `backendMaterialized`, `physicalName`, `readyAtEpoch`,
  `fts5Available`) para hacer visible el estado real del indice de busqueda en
  tiempo de ejecucion.

La surface wire local queda verificada tambien contra cliente PyMongo real para
familias administrativas ya soportadas como:

* `listCollections`
* `listDatabases`
* `collStats`
* `dbStats`
* `listIndexes`
* `createIndexes`
* `dropIndexes`
* `findAndModify`
* `count`
* `distinct`
* `dbHash`
* `validate`
* `explain`

La exportacion publica queda disponible en:

```python
from mongoeco.compat import (
    export_database_command_catalog,
    export_database_command_option_catalog,
)

command_catalog = export_database_command_catalog()
option_catalog = export_database_command_option_catalog()

assert command_catalog["find"]["family"] == "admin_read"
assert command_catalog["find"]["supports_comment"] is True
assert "comment" in command_catalog["find"]["supported_options"]
assert option_catalog["find"]["batchSize"]["status"] == "effective"
```

Regla de mantenimiento:

* no se debe promocionar una opción a `effective` sin test observable
* no se debe aceptar una opción nueva sin registrarla en esta matriz
  * `max_time_ms` en `find_one_and_*`
  * `hint`, `comment`, `let`, `batchSize/maxTimeMS` en `aggregate`
* delta real desde `4.11+`:
  * `sort` en `update_one`
  * `sort` en `replace_one`
  * `sort` en `UpdateOne(...)` y `ReplaceOne(...)` para `bulk_write`
* explícitamente no soportado en `4.9+`:
  * `max_time_ms` en `update_one`, `update_many`, `replace_one`,
    `delete_one` y `delete_many`

## 13. Surface wire declarada dentro de 8.0 / 4.x

Dentro del alcance soportado de `MongoDB 8.0` y `PyMongo 4.x`, el proxy wire
declara ya cobertura contractual para familias administrativas y de control
que antes quedaban menos fijadas por tests reales:

* introspeccion/control:
  * `buildInfo`
  * `listCommands`
  * `connectionStatus`
  * `serverStatus`
  * `hostInfo`
  * `getCmdLineOpts`
  * `whatsmyuri`
  * `profile`
  * `dbHash`
* admin read/stats:
* `count`
* `distinct`
* `collStats`
* `dbStats`
* `validate`
* `explain`

En agregacion local se considera ya tambien parte del subset estable:

* `$collStats` como stage inicial de introspeccion local
  * `count`
  * `storageStats`

Ademas, el proxy endurece la validacion temprana de payloads malformed para:

* `auth`: `authenticate`, `saslContinue`
* `sessions`: `endSessions`, `commitTransaction`, `abortTransaction`
* `cursor`: `getMore`, `killCursors`

El objetivo es que el wire falle antes y con mensajes publicos estables,
evitando que errores de shape atraviesen varias capas antes de materializarse.

## 14. Qué no hace `mongoeco`

`mongoeco` no:

* infiere la semántica del servidor MongoDB a partir de la versión instalada de
  `pymongo`
* acepta silenciosamente majors nuevas de `pymongo`
* mezcla dialecto de servidor y perfil de driver en una sola opción

## Backend regex opcional

Por defecto, las consultas, las expresiones regex y JSON Schema pattern usan
Python `re`. Para el subset PCRE2 comprobado, instala `mongoeco[pcre2]` y define
`MONGOECO_REGEX_BACKEND=pcre2` **antes de importar mongoeco**. La selección queda
fijada durante el proceso; cambiarla exige reiniciarlo. Un backend desconocido o
la dependencia solicitada ausente produce RuntimeError al usar regex, sin fallback
por patrón. El extra fija pcre2 0.7.1 (libpcre2 10.47).

Se comparten ejecución y caché, conservando validadores y errores propios de
consulta/agregación/schema. Las clases word/digit son ASCII por defecto; (*UCP)
y las propiedades Unicode conservan su significado PCRE2. Los diferenciales
7/8/9 cubren keep-reset, branch-reset, capturas, offsets Unicode, opciones, match
vacío y límites de ejecución. No se promete equivalencia PCRE2 universal.
Search-v1 y `mongoeco.types.Regex.compile()` mantienen su contrato Python.

Distribución comprobada: macOS arm64, CPython 3.13/3.14 con wheel del binding y
3.15 con wheel construido desde fuente. La disponibilidad de PCRE2 en otros
sistemas depende del extra; el backend por defecto no requiere ese paquete.

## Subset de bucketAuto.granularity

`$bucketAuto` admite R5/R10/R20/R40/R80, 1-2-5, E6/E12/E24/E48/E96/E192 y
POWERSOF2. Las fronteras preferidas pueden absorber valores y reducir el número
de buckets; los acumuladores se calculan sobre esa partición. Se conservan
los tipos BSON y las cohortes Decimal128 observadas contra MongoDB 7/8/9, sin
depender del contexto decimal ambiente. Los dominios negativos, no numéricos,
NaN y las opciones inválidas se rechazan. El camino sin granularity no cambia.

## Subset de validación de documentos

JSON Schema distingue `type` de `bsonType`; soporta enum, required, properties,
additionalProperties booleano o schema, items como schema, allOf/anyOf/oneOf/not,
límites de longitud/tamaño, pattern, minimum/maximum con exclusividad,
multipleOf y uniqueItems. title/description son anotaciones. Las restricciones
conocidas fuera del subset (dependencies, patternProperties, additionalItems,
minProperties/maxProperties) se rechazan explícitamente. No se promete todo
JSON Schema ni toda la sintaxis PCRE de MongoDB.

`collMod` admite cambios de validator, validationLevel y validationAction en los
motores incluidos; otras opciones siguen fuera del subset. Los validators MQL
usan la collation de colección, mientras enum es binario. `$merge` valida un
reemplazo sin cambios en dialecto 9 y lo omite en 7/8, según las capturas nativas.
`$out` no tiene implementación local y se rechaza sin escribir; este incremento
no introduce una implementación parcial del stage.

## Conservación de filtros Search y rutas MQL

Los filtros de vectorSearch y `$match` downstream conservan los matches MQL
antes de ranking y ventanas. Las claves de enteros no pierden precisión sobre
2**53; las formas no representadas por postings mantienen evaluación residual.
Search-v1 conserva su semántica local de presencia de campo, rangos y facets.
La elegibilidad se contrasta con MongoDB Community; no es una garantía Atlas
ni de recall ANN sobre datasets arbitrarios.

El traversal MQL distingue ramas ausentes de arrays sin hojas, posiciones de
array de campos numéricos y operandos atómicos de elemMatch. Comparte sus hojas
entre find, agregación, selección de escrituras y residual Search. La extracción
de claves de índice conserva su contrato anterior; la fixture SQLite heredada
verifica lectura/hint, unicidad parcial y reapertura sin imponer una migración.

## `$mod` de consulta

Primero se comprueba el tipo numérico de ambos argumentos. Después se
truncan hacia cero a int64 durante preparación;
NaN/Infinity, valores fuera de rango y divisor cero tras truncar dan error 2,
incluso sin filas. Los candidatos se convierten al mismo dominio: un valor
no numérico, no finito o fuera de rango no coincide. El resto conserva el signo
del dividendo y no usa tolerancia flotante. Decimal128 participa sin perder
precisión. Estas comparaciones se verifican con valores BSON válidos; el rechazo
general de tipos Python no codificables, incluido Decimal crudo en filtros de la
API directa, sigue dentro del pendiente histórico B07.
El operador de agregación conserva su aritmética propia.

SQLite mantiene `%` para enteros escalares representados sin tags. Arrays,
doubles y numerics BSON etiquetados usan el matcher común. `$pull` aplica un
predicado de campo al elemento, incluyendo un nivel de traversal; elemMatch
liga el elemento atómicamente. Sus controles de escritura conservan estado y
recuperación mediante el observador común de paridad.

El universo vectorial local exige coordenadas numéricas finitas y dimensiones
compatibles. Memory, scoring de referencia y SQLite comparten la extracción;
USearch enumera slots compactos sobre vectores válidos. Los controles incluyen
embeddings inválidos, reparación y recreación del índice con otras dimensiones.
Las reglas de cuantización y score permanecen separadas de los filtros BSON.

## Recorrido local con graphLookup

Memory y SQLite ejecutan `$graphLookup` sobre colecciones de la misma base,
incluidos pipelines anidados. El recorrido usa la collation de la operación,
deduplica por `_id` y produce `depthField` como BSON int64. El orden del array
no forma parte del contrato. El recorrido local aplica un presupuesto de
100 MiB estimados por documento de entrada y el plazo de la operación.
Al agotar el presupuesto devuelve 40099 en 7.0/8.0 y 292 en 9.0, incluso
cuando se solicita `allowDiskUse`.
La carga de la colección destino usa el mecanismo compartido de agregación. Un índice
auxiliar acotado por el presupuesto de materialización del motor puede reducir
los candidatos por nivel. Los niveles con regex y los recorridos con collation
no simple se resuelven por escaneo.
Vistas, colecciones distribuidas y volcado a disco durante el recorrido quedan
fuera del subset local.

## Límites del incremento F00–F11

Database.client conserva el cliente propietario, incluidas las copias con opciones;
los handles async construidos directamente con un motor carecen de propietario
y devuelven None. command(nombre, valor) y rename(dropTarget=...) usan los
compiladores existentes. Los metadatos públicos conservan v y omiten unique
intrínseco en _id_; el SPI sigue representando su unicidad obligatoria.

Views/viewOn, capped, return_key/show_record_id y los campos raw returnKey/
showRecordId quedan fuera del subset. Se rechazan sin crear namespaces ni
modificar documentos. `$out` es un stage reconocido sin implementación local
(CommandNotSupported, 115), distinto de un stage desconocido (40324).
Las extensiones registradas conservan su precedencia. Natural sort/hint de find
sigue soportado, sin prometer identidad física pública recordId.

La agregación raw a nivel de base admite aggregate:1 con origen documents y
conserva reloj y let; no añade otros orígenes de base. Las fechas conservan el
dominio datetime representable y los formatos enumerados por el runtime; los
bins usan la referencia nativa de 2000 y las zonas IANA disponibles en el sistema.
No se promete todo BSON Date ni todo formato del servidor. Casing conserva su
subset de caracteres y trim su conjunto explícito, sin extender soporte PCRE.

### Cursor de agregación de base de datos

`db.aggregate(pipeline, batchSize=1)` devuelve un cursor nativo de agregación.
Con `AsyncDatabase`, se abre con `await db.aggregate(...)`. En ambos casos
la primera respuesta se prepara al abrir el cursor. `batchSize=0` permite
posponer la lectura de filas. También se admite `cursor={"batchSize": n}` para
el lote inicial. Si se facilitan ambas opciones, prevalece `batchSize`. Cada
lectura posterior de otro lote requiere la misma transacción de apertura.
Las filas que ya llegaron al cliente se pueden consumir. El cursor admite iteración, `to_list` y cierre
explícito. Se aplican las opciones BSON de la base y el origen admitido es
`$documents`.

```python
cursor = await db.aggregate([{"$documents": [{"n": 1}, {"n": 2}]}], batchSize=1)
try:
    async for row in cursor:
        print(row["n"])
finally:
    await cursor.close()
```

### Diagnóstico público de capacidades locales

`mongoeco.errors.unsupported_capability(error)` devuelve un
`UnsupportedCapability` cuando MongoEco identifica la operación y la opción
que exceden su implementación. El diagnóstico incluye el motor y el dialecto
cuando se conocen. Funciona con errores nativos y con excepciones PyMongo
recibidas del proxy. Un resultado `None` deja la excepción disponible para
su tratamiento habitual.

```python
from mongoeco.errors import unsupported_capability

try:
    db.create_collection("events", capped=True, size=8192)
except Exception as error:
    limitation = unsupported_capability(error)
    if limitation is None:
        raise
    print(limitation.operation, limitation.option, limitation.engine, limitation.dialect)
```

Entre los diagnósticos explícitos están las colecciones capped y vistas,
`returnKey` y `showRecordId` en comandos, la etapa `$out`, orígenes de
agregación de base como `$currentOp` y el renombrado entre bases. El campo
BSON del error es `mongoecoUnsupportedCapability`. Un error de validación,
un operador desconocido o el código 115 por sí solo carecen de esa señal.
En peticiones compuestas solo se emite el diagnóstico cuando MongoEco ha
validado también las opciones acompañantes.

### Predicados locales con `$where`

El filtro local acepta expresiones como `this.age >= 18 and doc["enabled"]`.
Los nombres `this` y `doc` representan el documento. Se admiten campos por
nombre o por clave de texto literal, índices de array enteros no negativos,
comparaciones simples de escalares y los conectores `and`, `or` y `not`.
Los literales admitidos son texto, números, `True`, `False` y `None`.
El signo se admite en un literal numérico, por ejemplo `this.saldo < -5`.
Los enteros BSON se comparan sin truncar y Decimal128 conserva su precisión.
Los conectores cortocircuitan y devuelven el operando seleccionado. Por ejemplo,
`(this.a or this.b) == 5` coincide con `{"a": 0, "b": 5}`. Las
comparaciones usan escalares de Python, incluido `True == 1`.
Una ruta ausente o un índice fuera del array es falso como predicado. En una
comparación con un ausente, tanto `==` como `!=` dan falso. Así se distingue
un nulo explícito al comparar con `None`. `not this.ausente` da verdadero.
La sintaxis fuera del subconjunto se rechaza con `ValueError`. Una operación
imposible sobre valores presentes, como ordenar texto frente a un entero,
produce `OperationFailure` durante la evaluación.
El intérprete limita cada expresión a 4.096 caracteres y 128 nodos sintácticos.
Las funciones Python, las llamadas, la aritmética y el JavaScript quedan fuera
del subconjunto. Para cálculos sobre campos se puede usar `$expr`.

### Índices wildcard y copias lógicas locales

Memory y SQLite conservan `wildcardProjection` en los índices con clave
`$**` de los dialectos 7.0, 8.0 y 9.0. Tanto `list_indexes()` como
`index_information()` devuelven la proyección instalada. Los índices admiten
rutas punteadas y proyecciones anidadas. Una proyección de exclusión omite los
subcampos de la ruta excluida. La inclusión de `_id` es explícita. Los planes
locales pueden usar las entradas de campo y valor en búsquedas de igualdad.
SQLite conserva el catálogo tras reabrir el fichero. Si una versión anterior
omitió la proyección, hay que recrear el índice con la definición original.

`mongoeco.backup.export_database` captura en una transacción las colecciones
nativas, incluidas las vacías, sus opciones, los índices ordinarios y Search
y los documentos. El archivo lógico es un diccionario versionado con valores
BSON etiquetados. Al serializar el diccionario, conserva el orden de los
campos BSON. El módulo `json` de Python lo mantiene por defecto.

```python
import json
from mongoeco.backup import export_database, restore_database

snapshot = json.dumps(export_database(source_client["catalogo"]))
restore_database(target_client["semilla"], json.loads(snapshot))
```

La restauración admite destinos Memory y SQLite y exige que los nombres de
colección del archivo estén libres. Ensaya la carga y contrasta el contenido
en una base aislada del mismo motor, dialecto y perfil. Después crea todas las
colecciones en una transacción del destino. Un error antes del commit revierte
la carga. La copia materializa la base en memoria y conserva los documentos
visibles según la política TTL. Los tokens de change streams, el historial y
las sesiones pertenecen al cliente de origen.

### Instante explícito de lectura

`find` y `aggregate` admiten el argumento local `read_at` en las APIs
síncrona y asíncrona de motores con reloj inyectable. El valor se normaliza a
UTC con precisión BSON y acompaña a ese cursor hasta su consumo. Dos cursores
de la misma colección pueden fijar instantes distintos. Sin ese argumento se
aplica el reloj configurado en el cliente. La caducidad TTL siempre usa el
reloj del cliente. El valor de `read_at` fija `$$NOW` para ese cursor.

```python
from datetime import UTC, datetime

instant = datetime(2026, 1, 1, tzinfo=UTC)
cursor = collection.find({"$expr": {"$lte": ["$ready", "$$NOW"]}}, read_at=instant)
```
