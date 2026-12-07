# Verificación del saneamiento posterior a 5.2.0

## Integridad de la escritura

Con PyMongo 4.20.2 y MongoDB 7.0.26, 8.0.16 y 9.0.2, los tres servidores
admitieron una imagen BSON de 16.777.216 bytes. Al añadir un byte, la inserción
falló con 10334. En un lote no ordenado se conservaron los documentos válidos
a ambos lados del elemento rechazado. Un elemento de 16.793.601 bytes en la
secuencia de un lote confirmado hizo fallar el comando entero antes de insertar
el primer documento. Las actualizaciones que hacían crecer el documento se
probaron también con operandos pequeños, para que la petición cupiera en el
mensaje y el servidor llegara a comprobar la imagen resultante.

La repetición contra Memory y SQLite con PyMongo 4.20.2 cubrió 144 casos
(ocho rutas, tres tamaños, tres dialectos y dos motores). Coincidieron con el
servidor correspondiente la clase de resultado o excepción, el código
comprobado y el conteo final. En el caso de la secuencia sobredimensionada, el
proxy devuelve un error de comando también en el dialecto 9.0. El SDK mantiene
la conexión utilizable.

En replica sets temporales de un miembro de esas mismas versiones se probaron
seis vías de duplicado de un índice único. Inserción individual, comando
`insert`, lote ordenado, lote no ordenado, actualización y `findAndModify`
devolvieron 11000 o lo incluyeron en `writeErrors`. En los 18 casos la
escritura siguiente y el commit dieron 251 con `TransientTransactionError`.
Fuera de la transacción solo quedó la fila inicial. Incluso el comando que
había informado `n: 1` perdió ese prefijo al abortar. Los focales de MongoEco
comprueban además las claves reutilizables, la nueva transacción de la misma
sesión y la ausencia de eventos del trabajo abortado.

## Admisión de lotes

Referencia anterior al refactor `208499b6`. macOS 15.6 arm64, CPython 3.14.5,
SQLite 3.53.4 en memoria, PyMongo 4.20.2 y dialecto 7.0. Cada celda muestra
la mediana de tres lotes en milisegundos (antes → después). Cada lote empieza
en una colección nueva. Las conexiones están abiertas y se comprueba el conteo
persistido fuera del intervalo cronometrado.

| Motor y entrada | 200 documentos | 400 | 800 |
|---|---:|---:|---:|
| Memory, colección | 11,7 → 12,9 | 23,5 → 25,3 | 49,8 → 54,4 |
| Memory, comando | 75,0 → 12,7 | 256,2 → 26,0 | 911,9 → 52,4 |
| Memory, wire | 77,9 → 12,3 | 250,6 → 25,2 | 895,7 → 50,9 |
| SQLite, colección | 24,3 → 26,8 | 48,2 → 52,6 | 94,1 → 104,9 |
| SQLite, comando | 213,0 → 26,3 | 656,2 → 52,0 | 2353,9 → 102,8 |
| SQLite, wire | 212,7 → 26,6 | 664,0 → 51,2 | 2328,0 → 99,8 |

En todas las repeticiones, el comando y wire pasaron de 200, 400 u 800
admisiones físicas a una. La colección ya hacía una por lote. El contador de
Memory observa la entrada común a la escritura individual y múltiple. SQLite
cuenta ambas entradas síncronas de escritura. Cada documento conserva su
propio resultado y ordinal de evento.

Para repetir la medición, ejecutar `python -m benchmarks.insert_admission` desde
el repositorio con PyMongo instalado. La salida JSON Lines incluye entorno,
tiempos individuales y contadores. El focal
`tests/integration/wire/test_insert_admission.py` verifica el trabajo físico
por tamaño y entrada.

## Construcción de índices únicos

En ambos motores, cada documento aporta las claves BSON de sus entradas.
Los elementos repetidos de un array comparten una entrada dentro del documento.
Una clave ya aportada por otro documento produce el error 11000 con la clave en
conflicto. En SQLite la comprobación y la publicación del índice comparten la
transacción de escritura. El focal de dos clientes intercala una inserción
conflictiva mientras el primer cliente está validando el índice.

Se midió `create_index("v", unique=True)` después de insertar documentos con
`_id = v = i` en orden ascendente, en colecciones nuevas. Se utilizó el mismo
entorno que en la medición de lotes, con tres repeticiones por celda y un
contador de llamadas a `unique_index_values` en ambas revisiones. Los tiempos
son medianas en milisegundos. La referencia es `2204570e`.

| Motor | Documentos | Tiempo antes → después | Extracciones antes → después |
|---|---:|---:|---:|
| Memory | 200 | 144,42 → 3,46 | 40.000 → 400 |
| Memory | 400 | 594,35 → 6,74 | 160.000 → 800 |
| Memory | 800 | 2.359,42 → 13,67 | 640.000 → 1.600 |
| SQLite | 200 | 149,41 → 5,20 | 39.800 → 200 |
| SQLite | 400 | 601,49 → 12,48 | 159.600 → 400 |
| SQLite | 800 | 2.394,05 → 31,93 | 639.200 → 800 |

Con 800 documentos, las 319.600 comparaciones por pares desaparecen. En Memory
la construcción del mapa físico de lectura requiere una segunda extracción.
El focal de coste usa arrays con claves repetidas para cubrir también multikey.

Se contrastaron doce casos con PyMongo 4.20.2 y MongoDB 7.0.26, 8.0.16 y
9.0.2. En los 72 contrastes con Memory y SQLite coincidieron el éxito o
rechazo, el código y la representación de `keyValue` observada por el SDK.
El corpus incluye alias numéricos, NaN, booleanos, subtipos binarios, orden
de campos, ausencia, null, arrays vacíos, sparse, multikey compuesto y
collation sobre strings anidados. Para dos arrays vacíos, el SDK devuelve
`null` en `keyValue` y el mensaje de duplicado conserva `undefined`.

## Identidad BSON en Memory

El índice de la colección asocia cada clave de igualdad BSON con sus
localizadores físicos. Una colección con collation mantiene también sus claves
de texto. Las lecturas conservan el orden del snapshot y verifican el predicado
sobre los candidatos. Ante un codec de almacenamiento externo, una identidad
ausente o una collation incompatible se mantiene la evaluación semántica. Las
raíces del índice participan en la copia, el rollback, el cambio de tipo de
`_id` y la publicación de la transacción.

Mismo entorno que en la medición de lotes, tres repeticiones por tamaño.
Referencia `2204570e`, con el mismo código de admisión por identidad que
`39732b2e`. Se insertaron `N` filas con `_id = v = i`. Se cronometró añadir
la fila `_id = N` y materializar un `$in` sobre 0, 2, N/2, N−1 y N. El
contador registró las filas enumeradas por el iterador completo de la
colección. Cada búsqueda devolvió los cinco registros.

| N | Inserción, ms antes → después | Búsqueda, ms antes → después | Filas enumeradas antes (insert / find) → después |
|---:|---:|---:|---:|
| 200 | 0,91 → 0,32 | 1,52 → 0,71 | 200 / 201 → 0 / 0 |
| 400 | 1,44 → 0,25 | 2,60 → 0,74 | 400 / 401 → 0 / 0 |
| 800 | 2,82 → 0,30 | 4,72 → 0,75 | 800 / 801 → 0 / 0 |

El índice tiene un coste de memoria. Una inserción de 5.000 filas pequeñas,
con los documentos de entrada ya creados y recolección de basura al final,
retuvo 2.883.309 bytes de asignaciones Python antes y 4.403.633 después
(según `tracemalloc`). El incremento observado fue de unos 304 bytes por fila.
La medida excluye asignaciones nativas que Python no rastrea.

Once observaciones por motor y dialecto coincidieron con MongoDB 7.0.26,
8.0.16 y 9.0.2 con el SDK 4.20.2. Se compararon los bytes BSON de las filas
seleccionadas por identificadores equivalentes, los rechazos 11000 y las
selecciones con collation explícita y heredada. El focal de transacciones
comprueba los bytes de `_id` antes y después de abortar una conversión de tipo
y la reutilización del identificador después de confirmar un borrado.

## Identidad BSON en SQLite

Referencia `533f043c`, mismo entorno que en la medición de lotes, ahora con
un fichero nuevo por repetición. Se cargaron documentos pequeños con
`_id = v = i`, se añadió `_id = N` y se leyeron los cinco identificadores
0, 2, N/2, N−1 y N. Medianas de tres repeticiones por tamaño y revisión. Se
comprobaron los cinco resultados y el conteo final. El tamaño de fichero se
tomó después de cerrar el cliente.

| N | Lote inicial, ms antes → después | Insert individual, ms | Búsqueda, ms | Decodificaciones (insert / find) | Fichero, KiB |
|---:|---:|---:|---:|---:|---:|
| 200 | 21,27 → 25,73 | 2,16 → 1,13 | 2,71 → 1,30 | 200 / 201 → 0 / 5 | 192 → 252 |
| 400 | 41,83 → 49,07 | 3,45 → 1,05 | 4,31 → 1,20 | 400 / 401 → 0 / 5 | 264 → 364 |
| 800 | 80,06 → 99,10 | 5,95 → 1,02 | 7,78 → 1,17 | 800 / 801 → 0 / 5 | 408 → 588 |

SQLite mantiene la clave de igualdad y el localizador físico en la misma
transacción que la fila. Las escrituras de versiones anteriores invalidan
la clave mediante triggers SQL. La consulta incluye las filas sin clave y las
de perfil de collation incompatible entre sus candidatos. La evaluación BSON
determina qué filas se devuelven, se cuentan o entran en la ventana. El focal
fuerza colisiones de hash y examina el plan del SQL ejecutado para comprobar
los accesos por clave de igualdad y por localizador.

La migración inicial conserva documentos y localizadores. La prueba de
interrupción comprueba el rollback del esquema auxiliar y la reapertura.
Se abrieron dos veces copias de las seis fixtures SQLite históricas. El primer
borrador también decodificaba campos ajenos a la identidad, lo que impedía
abrir sin SDK una base con un valor BSON Code en otra colección. La migración
lee únicamente el identificador y conserva como candidatas las identidades
que el entorno no puede decodificar.

Se cruzaron ficheros en ambas direcciones entre PyMongo 4.20.2 y la instalación
sin SDK con trece identificadores, incluidos ObjectId, Decimal128, NaN,
infinidades, binario con subtipos 3 y 4 y UUID estándar. Los once casos del
diferencial de identidad coincidieron con las observaciones nativas registradas
para cada una de las tres versiones de MongoDB.

Una sonda adicional de SPI encontró un borrado incorrecto en una colección
SQLite con dos filas. Tras perder `_id` la fila situada en el localizador de
42, `delete_document(42)` borraba la otra fila, con `_id: null`. La búsqueda
de otro número también podía devolver el documento sin identificador. Los
focales de ambos motores comprueban los registros conservados y el rechazo con
código 66 al intentar modificar por un alias una fila desalineada. SQLite
resuelve y verifica el localizador bajo la misma transacción de escritura que
lo elimina. Un segundo escritor comprueba ese aislamiento durante la selección.

Con una colección de collation simple y los identificadores `"a"` y `"A"`,
una consulta con collation inglesa de fuerza 1 selecciona ambos. En el caso
reproducido, `update_many` informó dos cambios y aplicó los dos incrementos a
una sola fila. La operación múltiple ahora retiene la identidad BSON de cada
fila seleccionada y vuelve a comprobar el filtro original con su dialecto y
collation. Se contrastaron consulta, conteo, incrementos por fila y borrado en
MongoDB 7.0.26, 8.0.16 y 9.0.2 con PyMongo 4.20.2. El focal también incluye
un dialecto local que compara texto sin distinguir mayúsculas.

## Catálogo SQLite antes de la fase 4

Se contrastó el commit `c6048ab9` con PyMongo 4.20.2 y tres servidores
temporales. El caso usa los mismos documentos y el mismo orden de operaciones
en Memory, SQLite y MongoDB. La consulta en todas las filas es `{"tags":"y"}`.

1. Insertar `{_id:1, active:true, tags:["y","x","y"]}` y
   `{_id:2, active:false, tags:["y"]}`. Leer los identificadores.
2. Crear el índice ascendente `eligible` en `tags` con
   `partialFilterExpression: {active:true}`. Repetir la consulta.
3. Insertar `{_id:3, active:false, tags:["y"]}`. Repetir la consulta y el
   conteo. Ejecutar `validate` con `full:true`.
4. Ejecutar `update_many` con el mismo filtro y `$set: {seen:true}`.
   Leer toda la colección para comprobar los identificadores modificados.
   Aplicar `delete_many` con el mismo filtro y comprobar el contador.

| Motor y dialecto | IDs antes del índice | Tras crear el índice | Tras insertar el tercero | Conteo / modificados / borrados | Claves de `_id_` / `eligible` |
|---|---|---|---|---|---|
| MongoDB 7.0.26, 8.0.16 y 9.0.2 | 1, 2 | 1, 2 | 1, 2, 3 | 3 / 3 / 3 | 3 / 2 |
| Memory 7.0, 8.0 y 9.0 | 1, 2 | 1, 2 | 1, 2, 3 | 3 / 3 / 3 | 1 / 1 |
| SQLite 7.0 y 8.0 | 1, 2 | 1 | 1, 3 | 2 / 2 / 2 | 1 / 1 |
| SQLite 9.0 | 1, 2 | 1, 2 | 1, 2, 3 | 3 / 3 / 3 | 1 / 1 |

En SQLite, crear el índice excluyó la fila 2 de sus entradas físicas. La
escritura posterior añadió una entrada para la fila 3, aunque tenía el mismo
`active:false`. En 7.0 y 8.0 la ruta de selección usó ese conjunto incompleto.
La fila 2 seguía en la colección tras el borrado. Corregir solo el mantenimiento
de entradas haría que esa ruta omitiera también la fila 3. El planificador
necesita demostrar que el filtro de la consulta implica el filtro parcial, o
usar un acceso que conserve todos los candidatos.

En otro fichero desechable se crearon dos documentos con `tags:["a","a","b"]`
y `tags:["b","c"]` y un índice completo en `tags`. Había cuatro entradas
multikey. Se quitó una y se duplicó otra conservando la cardinalidad total.
Antes y después, `validate` devolvió `valid:true`, `nrecords:2` y
`keysPerIndex.tags:1`. El verificador debe comparar valor, localizador y
multiplicidad bajo una misma lectura, y distinguir las claves lógicas de
las filas auxiliares que utiliza SQLite para acelerar ciertas consultas.

### Coste de buscar un elemento de texto en un array

Se repitió el corpus de la revisión en SQLite sobre fichero, dialecto 7.0,
CPython 3.14.5 y SQLite 3.53.4. Cada documento tenía `_id=f"id{i:06d}"`,
`v=i` y `tags=[f"t{i%50}",f"u{i%333}"]`. Se barajaron con `Random(1)`.
Se materializó `find({"tags":"u7"})` y se comprobaron todos los identificadores
en cada repetición. Tiempos medianos de cinco lecturas tras calentar cada plan.
Una lectura adicional con un callback por cada mil instrucciones de la máquina
virtual SQLite midió el trabajo, por separado del cronometraje.

| Documentos | Aciertos | Sin índice, ms | Con índice, ms | Miles de instrucciones sin / con índice |
|---:|---:|---:|---:|---:|
| 400 | 2 | 1,14 | 16,46 | 12 / 1.928 |
| 800 | 3 | 1,27 | 58,41 | 24 / 7.695 |
| 1.600 | 5 | 1,90 | 228,72 | 48 / 30.750 |

Sobre el SQL capturado en la conexión de lectura, `EXPLAIN QUERY PLAN`
mostró una búsqueda de documentos por namespace y una subconsulta correlacionada
que accedía a `multikey_entries` por `collection_id` e `index_name`. El valor
buscado quedaba fuera de las columnas de acceso. Al duplicar el corpus se
cuadruplicó el trabajo con índice en los dos intervalos observados.

El orden de implementación de esta fase queda así para conservar una referencia
independiente en cada paso.

1. Verificar entradas físicas y contar claves lógicas. Cubrir explícitamente la
   pérdida y duplicación compensadas y la ausencia de escrituras de reparación
   al validar.
2. Proteger selección y mantenimiento de índices parciales. Incluir lecturas,
   ventanas, conteos y mutaciones antes y después de crear el índice, también
   tras reabrir una base escrita con la versión anterior.
3. Corregir rename y la reutilización del nombre original. Versionar el backfill
   y comprobar rollback, dos clientes y cero escrituras de backfill en la
   segunda apertura. Validar entradas en copias de fixtures históricas.
4. Optimizar esta consulta sobre un índice elegible. Comparar IDs y SQL
   ejecutado con índice, sin índice y con la traducción desactivada en los
   tres dialectos. El contador de trabajo permite evaluar el escalado sin
   fijar en CI un umbral de milisegundos dependiente del equipo.

### Verificación independiente

El comando valida los registros y las tablas auxiliares escalares y multikey
bajo un mismo snapshot SQLite. Distingue entrada ausente, sobrante, duplicada,
huérfana y ausencia del índice SQL declarado. Un test elimina y duplica claves
manteniendo el total, y otro elimina el índice físico y captura el SQL de
validación para descartar escrituras de reparación. Un segundo cliente inserta
una fila después de leer el catálogo y antes de comparar los datos.

En los dos motores, cuatro registros aportaron cuatro claves de identidad,
cinco al índice de tags con collation de fuerza 1, tres al compuesto parcial y
una al sparse. MongoDB 7.0.26, 8.0.16 y 9.0.2 con PyMongo 4.20.2 devolvieron
los mismos cuatro conteos. Los índices especiales de texto, geoespaciales y
wildcard emulados se identifican con un aviso cuando el recuento físico está
fuera de la implementación local.

Se repitió además la secuencia completa del índice parcial en SQLite tras
corregir selección y escrituras. Los tres dialectos devolvieron los mismos
identificadores, conteos, actualizaciones y borrados que los tres servidores.
El test cubre claves escalares y arrays, cambio de pertenencia al índice en
ambos sentidos, ventana ordenada y reapertura. Las rutas que solo conocen el
campo usan un índice completo y visible o conservan la evaluación del filtro.

### Renombrado y reutilización del nombre anterior

Los índices nuevos tienen nombres físicos persistidos independientes del nombre
de la colección. Se eliminan tres callbacks de generación de nombres ordinarios.
Actualizar un índice Search conserva su recurso físico. Después de un rename se
invalidan las cachés locales de búsqueda de ambos namespaces. Una prueba con un
segundo cliente que ya había leído ambas colecciones detectó una causa adicional
de resultados vacíos: el identificador de colección cacheado seguía apuntando al
antiguo destino. Sobre fichero se consulta el identificador en la conexión que
lee o escribe las entradas auxiliares.

Se contrastó rename con dropTarget, recreación del mismo índice en el namespace
original, lecturas con hint, borrado del original y validate del destino con
PyMongo 4.20.2 y MongoDB 7.0.26, 8.0.16 y 9.0.2. Los focales locales cubren
también índices textuales y vectoriales, escritura desde el segundo cliente y
copias de las bases 4.5.0 y 4.10.1. En un fichero SQLite nuevo con un índice
multikey y dos entradas distintas por registro, tres lotes por tamaño dieron
medianas de 34,62 → 35,21 ms (200), 68,46 → 77,40 ms (400) y
147,34 → 153,77 ms (800) respecto a `e9b9f7ee`. El coste adicional afecta a
la resolución del namespace compartido entre clientes.

### Migración de entradas auxiliares

La primera apertura de un fichero anterior reconstruye las claves escalares y
multikey en la transacción de apertura. Recalcula la pertenencia parcial y las
puntuaciones de tipo históricas a partir del documento. Los nombres físicos
derivados se guardan en el catálogo antes de posibles renombrados. El marcador
de versión se confirma con los datos. Se probaron un fallo después de procesar
la primera fila, recuperación, versión futura y dos aperturas simultáneas. Solo
un cliente ejecutó el backfill. Se validaron diez colecciones de seis fixtures
en copias independientes. La instalación sin SDK abrió las seis e hizo una ida
y vuelta de UUID estándar en cada una.

En SQLite 3.53.4 sobre fichero, con documentos pequeños e índice escalar en
`v`, las medianas de cinco aperturas y listado de colecciones fueron
2,57 → 2,00 ms para 101 documentos y 8,29 → 1,66 ms para 800. La revisión de
referencia `e9b9f7ee` ejecutaba un borrado y 101 u 800 reinserciones por
apertura. El candidato ejecutó cero escrituras de backfill en ambos tamaños.

### Consulta multikey después de la migración

Para la igualdad de texto, SQLite busca los localizadores del array por
colección, índice, puntuación de tipo y valor una vez por consulta. Conserva el
predicado escalar sobre el documento. El plan capturado en 7.0 y 8.0 usa
`LIST SUBQUERY` y la búsqueda por las cuatro columnas. El dialecto 9.0 conserva
su evaluación en Python. En los tres dialectos se comparó el conjunto de IDs
con índice, sin él y con la traducción SQL desactivada. Un corpus mixto de
arrays, escalar, duplicados, ausencia, null, número y diferencia de mayúsculas
devolvió los mismos cuatro IDs que MongoDB 7.0.26, 8.0.16 y 9.0.2 con
PyMongo 4.20.2, tanto antes como después de crear el índice.

Se repitió el corpus barajado de la fase 4 en el mismo entorno. Medianas de
cinco lecturas con SQLite sobre fichero, prueba del conjunto exacto de IDs y
una lectura separada con contador de instrucciones por cada mil. Referencia
`e9b9f7ee`.

| Registros | Con índice antes → después (ms) | Miles de instrucciones antes → después | Sin índice en el candidato (ms) |
|---:|---:|---:|---:|
| 400 | 16,02 → 0,99 | 1.928 → 5 | 1,12 |
| 800 | 59,85 → 1,32 | 7.695 → 10 | 1,56 |
| 1.600 | 232,29 → 1,69 | 30.750 → 20 | 2,09 |

La lectura exterior aún inspecciona el namespace para resolver escalares. Para
esta consulta, el trabajo crece linealmente en el intervalo medido. El focal de
coste compara las instrucciones al duplicar el corpus. Estos datos permiten
conservar el formato persistido de las claves. Los rangos, índices compuestos
y collations requieren sus propias mediciones.

### Coste de las fechas vencidas fuera de un índice TTL parcial

SQLite sobre fichero, reloj fijo y cinco lecturas públicas de la misma fila.
Con un índice TTL sobre `expires` restringido a `active: true`, se insertaron
documentos con la fecha vencida y `active: false`. En `169d6be7`, un solo
documento provocó cinco aperturas de escritura y cinco cargas para comprobar
el vencimiento. Con cien documentos hubo cinco aperturas y quinientas cargas.
Los documentos sobrevivieron en ambos casos.

Al aplicar la pertenencia al índice antes de programar la fecha, los dos
contadores bajaron a cero en ambos tamaños. El focal también introduce cien
entradas vencidas de formato anterior y reabre el fichero. La primera purga
corrige las agendas bajo el bloqueo de escritura y conserva el vencimiento
futuro de otro índice TTL que sí incluye los documentos. Al alcanzar la segunda
fecha se eliminan los cien documentos.

## Alcance del conflicto y reintentos de transacción

Se probaron tres intercalaciones con PyMongo 4.20.2 en replica sets temporales
de un miembro de MongoDB 7.0.26, 8.0.16 y 9.0.2. Las colecciones y el
documento inicial existían antes de empezar. En cada caso se leyó el estado
confirmado desde fuera de la sesión.

| Intercalación | Resultado en las tres versiones |
|---|---|
| Insertar 1 en A dentro de la transacción, insertar 2 en B fuera, confirmar | A contiene 0 y 1. B contiene 0 y 2. |
| Insertar 1 dentro e insertar 2 fuera en la misma colección, confirmar | Se conservan 0, 1 y 2. |
| Leer 0 en el snapshot, incrementarlo fuera y después incrementarlo dentro | El update dentro de la transacción devuelve 112 y `TransientTransactionError`. Solo se conserva el incremento externo. |

En MongoEco, la primera intercalación falla de dos formas. Memory acepta la
escritura en B y rechaza el commit de A sin código ni etiqueta. SQLite sobre
fichero con un único cliente rechaza la escritura externa con
`InvalidOperation` y confirma A. Un detector por colección bastaría para la
primera intercalación. La segunda exige distinguir registros dentro de ella.
También se deben proteger claves únicas compartidas y conflictos con cambios
de catálogo aunque los identificadores de los documentos sean distintos.

En otra sonda, cancelar la tarea de `with_transaction` tras una inserción dejó
activa la transacción en ambos motores. En SQLite un segundo escritor del mismo
cliente quedó rechazado hasta el aborto explícito. Se inyectó después un único
error en el hook de commit. Tanto con `TransientTransactionError` como con
`UnknownTransactionCommitResult` se ejecutó el callback una vez y el commit
dos veces con el mismo número de transacción. PyMongo 4.20.2 distingue los
casos en sus implementaciones sync y async: con la primera etiqueta la unidad
reintentable incluye el callback y con la segunda se vuelve a intentar el commit.

La prioridad de la fase 5 es fijar estas intercalaciones y la cancelación en
pruebas con estado final y eventos. Para la pérdida de respuesta después del
commit, el criterio es un solo efecto persistido y una sola secuencia de evento
aunque haya dos intentos de confirmación. El límite de un escritor en SQLite
requiere medir por separado solapamiento lógico y duración de su bloqueo físico.

### Reintento de la función o de la confirmación

Con PyMongo 4.20.2 y un fallo único de `commitTransaction` inyectado en cada
replica set (7.0.26, 8.0.16 y 9.0.2), el monitor del SDK observó dos commits
en ambos casos. Ante un resultado desconocido el número de transacción fue el
mismo y el callback se ejecutó una vez. Ante un fallo transitorio cambió el
número y el callback se ejecutó dos veces. Cada caso dejó una sola fila.

Los focales de Memory y SQLite inyectan el fallo antes del commit físico y,
para el resultado desconocido, también después. Comprueban números de
transacción, filas recuperables por índice único y un solo evento. Si se agotan
los intentos con ambas etiquetas se propaga el error. La cancelación de un
callback async libera la clave y el escritor sin cerrar la sesión. En la
instalación sin SDK se reintentó una transacción con un UUID estándar y se
leyó el valor original en ambos motores. MongoEco conserva el límite local
de tres intentos. El contraste con el SDK cubre qué trabajo se repite.

### Publicación concurrente en namespaces distintos de Memory

Un snapshot activo registra las colecciones y bases publicadas por otros
escritores, incluidos sus commits. La decisión de conflicto se toma bajo el
mismo bloqueo que instala documentos, índices y eventos. Las escrituras de
colecciones independientes sobreviven en ambos órdenes. Un drop de base sigue
en conflicto con la escritura concurrente en cualquiera de sus colecciones.
Un conflicto al confirmar termina la transacción y devuelve 112, WriteConflict
y TransientTransactionError. Se comprobaron datos, catálogo, TTL y las dos
políticas de publicación de eventos. Las unidades físicas siguen siendo
distintas en Memory y SQLite.

### Escrituras concurrentes dentro de la misma colección de Memory

La publicación documental conserva los localizadores escritos durante el
snapshot, aunque la entrega de eventos esté desactivada. Un update sobre una
fila que cambió desde su lectura devuelve 112 en la escritura y la siguiente
confirmación devuelve 251. En el proxy, PyMongo 4.20.2 repitió el callback,
leyó la nueva versión y conservó la inserción externa en otro registro.

Si hay escrituras documentales independientes en la misma colección, el commit
aplica las mutaciones privadas a una copia de las raíces persistentes actuales
y revalida identidad y unicidad antes de instalarlas. El focal de dos sesiones
comprueba un índice multikey único, cambios parciales descartados al colisionar
en la última fila, orden de eventos y búsqueda por índice tras confirmar. Otro
focal comprueba tipo BSON y posición natural tras sustituir un entero por su
equivalente float. Los cambios de catálogo conservan su alcance por namespace.

Con CPython 3.14.5, dialecto 7.0 e índice único escalar, un update transaccional
y otro externo sobre registros distintos daban conflicto antes del cambio. En
cinco repeticiones por tamaño el candidato leyó dos imágenes durante el commit
en todas las ejecuciones (200, 800 y 3.200 filas). Las medianas de confirmación
instrumentada fueron 0,147 / 0,145 / 0,143 ms. El coste adicional de seguimiento
depende de los registros modificados mientras hay snapshots activos. Este
ensayo no caracteriza transacciones largas con muchas versiones intermedias.

### Compactación del journal con retención acotada

Cuando una inserción expulsa un evento, su entrada incremental incluye el
nuevo desplazamiento inicial en el contenido autenticado por el checksum v2.
La recuperación aplica ese suelo incluso al reabrir con retención ilimitada.
El snapshot v1 se reescribe al alcanzar los límites por entradas o bytes, o
al solicitar compactación. El lector acepta entradas v1 y v2 anteriores.

CPython 3.14.5, fichero nuevo, sin fsync ni límite de bytes, tres repeticiones.
Cada evento contiene identidad entera y una cadena de cien caracteres. Se
midieron por separado los bytes anexados y los snapshots escritos. Se comprobó
la ventana completa y el siguiente token al reabrir con retención ilimitada.
Referencia 95ecdcee.

| Retención / eventos | Compactaciones | Bytes de snapshot | Bytes anexados | Mediana sin observador, ms | Con un observador, ms |
|---|---:|---:|---:|---:|---:|
| 6 / 12 | 6 → 0 | 8.482 → 0 | 3.919 → 4.069 | 3,21 → 0,96 | 3,22 → 0,83 |
| 64 / 256 | 193 → 4 | 2.863.663 → 59.296 | 84.664 → 89.740 | 357,89 → 24,13 | 361,49 → 24,34 |
| 256 / 1.024 | 769 → 4 | 45.703.455 → 237.548 | 339.713 → 360.341 | 5.333,85 → 95,15 | 5.226,32 → 93,11 |

El focal de coste fija cuatro condiciones observables: retención exacta, tres
compactaciones por 96 eventos con ventana de 32, hueco de secuencia al añadir
un drop tras el último snapshot y mismo estado de reanudación al reabrir.

### Cierre de SQLite bajo bloqueo

Se mantuvo un `BEGIN IMMEDIATE` en una segunda conexión sobre fichero. Antes,
el último close agotó el busy timeout de prueba de 30 ms, lanzó ExceptionGroup
y dejó abiertas las conexiones de datos y control. Ahora la desconexión final
revierte una escritura propia sin terminar, intenta retirar los consumidores
efímeros y cierra ambos handles incluso si el mantenimiento falla. Cuando el
bloqueo es ajeno, vence el lease efímero por la vía existente. Un error de
mantenimiento de otra clase se propaga tras liberar los recursos.

Se comprobaron dos clientes construidos con `with_options`, una transacción
externa que siguió abierta, el registro de heartbeat, la reutilización del
motor y el cierre de los hilos de su ejecutor dedicado tras fallo inyectado.
Con y sin observador hubo un hilo de heartbeat por motor conectado. Tras cerrar
el último cliente quedó cero. El pool compartido de proceso retuvo un worker
reutilizable entre clientes. El número de watchers no cambió ese resultado.

### Sentencias del outbox por lote físico en SQLite

El lote mantiene los efectos y las identidades de replay en la misma transacción
que los documentos. Calcula la retención antes del commit una vez por lote. El
despacho consulta la secuencia más nueva sin calcular el informe diagnóstico
completo. La compactación comprueba juntos el checkpoint mínimo, la secuencia
más alta y el suelo ya publicado. Omite las escrituras cuando esos límites
siguen vigentes y conserva la ventana independiente de identidades.

SQLite 3.53.4 sobre fichero, índice escalar en v y un documento previo. Se
capturaron ambas conexiones durante un insert_many de 1 y otro de 200 filas,
una ejecución con observador y otra sin él. Referencia 98501c9f. En ambos
casos se obtuvieron los mismos conteos.

| Filas | Sentencias totales | Sentencias con tablas del outbox | DELETE del outbox |
|---:|---:|---:|---:|
| 1 | 79 → 66 | 35 → 22 | 4 → 1 |
| 200 | 6.049 → 4.643 | 2.224 → 818 | 402 → 1 |

La prueba del comando con 16 y 64 filas cuenta las comprobaciones físicas de
retención del escritor. También lee todos los eventos en orden y contrasta
las secuencias de la tabla de identidades después de la entrega. Los checkpoints
de los callbacks siguen avanzando por evento.

## Riesgos pendientes en el wheel de `75bce876`

### Persistencia del historial y cierre del cliente

Se abrieron dos clientes independientes en el mismo proceso, cada uno con
su propio `SQLiteEngine`, sobre el mismo fichero y el mismo journal. Se usó
retención de 128 eventos y un umbral de compactación de 100 bytes. El primer
cliente insertó el documento 0 antes de abrir el segundo. Los dos alternaron
inserciones de los identificadores 1 a 8. La colección devolvió nueve documentos.
Cada cliente informó cinco eventos retenidos. El snapshot final del journal
contenía los tokens 1, 3, 5, 7 y 9. La retención configurada tenía capacidad
para conservarlos todos. Se reprodujo con el wheel instalado y PyMongo 4.20.2.

Dos observaciones independientes delimitan el problema de recuperación y cierre.

- Tras anexar cinco bytes de una entrada JSON incompleta al log de un evento,
  el hub abrió y vio el evento válido. Después de publicar el segundo, la
  siguiente apertura terminó con `OperationFailure`. La recuperación debe
  permitir volver a escribir y volver a abrir. Una entrada con checksum
  incorrecto y terminador completo requiere un caso distinto.
- Dos entradas concurrentes al mismo contexto de `AsyncMongoClient` sobre
  SQLite dejaron dos adquisiciones del motor. Después de cerrar el cliente,
  quedó una adquisición y la conexión física siguió abierta. La sonda liberó
  esa adquisición explícitamente al terminar.

La prioridad de la fase 5 es establecer quién puede avanzar y compactar el
journal. La prueba de salida es reanudar desde un token ya entregado y
recuperar todos los cambios confirmados en orden, también después de una
compactación y un relevo de escritor. Hay que cubrir vistas de
`with_options`, motores independientes y procesos distintos. La observación
anterior cubre dos motores en un proceso. Para la propiedad del cliente, dos
aperturas concurrentes seguidas de un cierre deben devolver el contador de
adquisiciones a su valor inicial.

### Oráculo por dialecto para las lecturas de la fase 6

Se ejecutaron las mismas ocho lecturas en MongoDB 7.0.26, 8.0.16 y 9.0.2
standalone y en Memory y SQLite con cada dialecto. Las seis configuraciones
locales usaron el wheel instalado, CPython 3.14.5 y PyMongo 4.20.2. Los tres
servidores dieron el mismo resultado en este corpus.

| Operación | Resultado de los tres servidores | Resultado local |
|---|---|---|
| Agrupar tres registros por un campo ausente | Un grupo con identificador null y cuenta 3 | Ambos motores lanzan `TypeError` en 7.0 y coinciden en 8.0 y 9.0 |
| Añadir un campo a un subdocumento mediante la etapa `$set` | Conserva el campo previo y añade el nuevo | Ambos motores pierden el campo previo en los tres dialectos |
| `$fill` lineal con eje 0, 1, 10 y valores 0, null, 10 | El punto intermedio vale 1 | Ambos motores devuelven 5 en los tres dialectos |
| `$toInt(Decimal128("12"))` | 12 | Error 241 en ambos motores y los tres dialectos |
| `$floor(Decimal128("1E+50"))` | NaN decimal | Coincide en las seis configuraciones |
| GeoJSON, `$nearSphere` con límite de 500 m | Origen y punto a 0,001 grados, en ese orden | Los seis incluyen primero el punto a 9 grados |
| `$gt: 0` sobre NaN, +∞, 1 y −∞ | Selecciona +∞ y 1 | SQLite pierde +∞ en 7.0 y 8.0. Coinciden Memory en los tres dialectos y SQLite en 9.0 |
| Orden ascendente del mismo corpus | NaN, −∞, 1, +∞ | SQLite 7.0 y 8.0 devuelven 1, +∞, −∞, NaN. El resto coincide |

Estos resultados fijan casos de regresión concretos para separar el tratamiento
de ausencia, la semántica de cada operador y las rutas SQL de selección y orden.
El ejemplo decimal de `$floor` sirve como control al corregir la conversión.

### Trabajo por fila

En cada motor se cargaron documentos con `_id = v = i` y dos particiones
uniformes por paridad. Se usaron las entradas públicas de colección. En la
ventana se midió la suma de las longitudes recibidas por la función de cálculo
de cada operador durante una única agregación. En `distinct` se contaron
comparaciones BSON y, en el conteo estimado, los documentos de la lista
materializada. Los resultados fueron idénticos en los dos motores.

| Documentos | Comparaciones para `distinct("v")` | Filas suministradas a cada uno de `$locf`, `$linearFill` y `$expMovingAvg` | IDs materializados para el conteo estimado |
|---:|---:|---:|---:|
| 80 | 3.160 | 3.200 | 80 |
| 160 | 12.720 | 12.800 | 160 |
| 320 | 51.040 | 51.200 | 320 |

En `distinct` conviene indexar candidatos con la igualdad BSON y la collation
efectiva, conservando el representante devuelto y la resolución de colisiones.
Cada ventana puede calcular los valores una vez por partición y operador.
Para el conteo estimado hay que conservar sesión, TTL, plazos y metadatos,
y comprobar con un consumidor SPI el camino de un motor externo. Estos tres
contadores permiten detectar regresiones con independencia de la velocidad
de la máquina.

### Coste de admisión de la caché vectorial de Memory

En el mismo wheel se crearon documentos con `_id` entero y un vector `v`
de componentes uniformes con semilla 741. El índice solo declara el campo de
vector y similitud coseno. Dos consultas idénticas devolvieron los mismos ocho
identificadores. Para la primera se llamó al estimador de la propia caché con
el límite configurado y, si rechazaba la entrada, con un límite diagnóstico
de 1 GiB. La decisión real mantuvo el límite de 32 MiB por entrada.

| Corpus | Bytes estimados del índice | Claves escalares distintas para la ruta `v` | Aciertos / fallos / rechazos en dos consultas |
|---|---:|---:|---:|
| 256 × 32 | 7.825.465 | 8.192 | 1 / 1 / 0 |
| 200 × 1.536 | 270.952.749 | 307.200 | 0 / 2 / 2 |

El grafo grande excede también el presupuesto total de 64 MiB. El
materializador indexa como valores escalares las coordenadas del vector aun
en este caso sin filtro. Para la fase 7 conviene medir el coste de materializar
solo las rutas escalares que vaya a utilizar el prefiltro, conservando el
resultado de los filtros mediante evaluación residual si procede. La estimación
de bytes describe el criterio de admisión del motor. El pico de RSS, el
coste de construcción y el recall necesitan medidas independientes.

### Coste de cargar el cliente

En cinco procesos nuevos con el wheel y el SDK instalados, se midieron las
medianas por paso. `import mongoeco` cargó dos módulos del paquete en 1,52 ms.
`from mongoeco import MongoClient` llevó el total a 203 e invirtió 258,92 ms
adicionales. En ese punto ya estaban en `sys.modules` NumPy, Shapely,
msgspec, jsonschema, CXP, rpds, PyMongo y bson. USearch seguía sin cargar.
Abrir el cliente Memory añadió 11,44 ms y dejó 219 módulos del paquete.
Insertar un documento y leerlo por identidad costó otros 0,77 ms. El primer
`explain` de esa consulta costó 227,69 ms y el segundo 72,90 ms.
Había una suite pytest ejecutándose en paralelo. Los tiempos caracterizan
este entorno y los recuentos identifican el paso donde se cargan dependencias.

La investigación de la fase 7 debe empezar en la resolución de
`MongoClient` y en la proyección del catálogo al generar `explain`.
Un consumidor debe poder modificar la respuesta de `explain` sin afectar
a las llamadas siguientes. La prueba mínima del árbol de trabajo conservó
la ida y vuelta de UUID estándar en Memory y SQLite sin bson ni PyMongo.

## Plan priorizado tras las primeras cuatro fases

El wheel de `75bce876` se ejecutó con PyMongo 4.20.2 y dos workers. Pytest
informó 65.531 pruebas pasadas, 1.136 omitidas y 406 fallos, desglosados en
46 pruebas y 360 subpruebas. Además pasaron 14.664 subpruebas. Es un
candidato intermedio. Esta ejecución incluyó las pruebas wire con loopback.
Los contrastes nativos con los tres servidores que figuran arriba se
ejecutaron por separado.

| Orden | Cambio | Criterio observable para pasar al siguiente bloque |
|---|---|---|
| 0 · regresiones del candidato | Corregir el doble registro en `system.profile` del comando `insert`. Revisar por separado las expectativas de migración, la construcción del doble de prueba de Memory, el registro de nodos del plan, los códigos de error y los hashes wire. | Un comando deja un registro con su comentario. Las fixtures originales permanecen íntegras y se contrasta el estado lógico de sus copias después de la migración. Cada ajuste de una prueba de estructura conserva su garantía observable. Repetir los fallos y la suite sobre el wheel resultante. |
| 1 · fase 5 | Recuperación del journal, propiedad del escritor y cierre concurrente. Cubrir también la representación del mismo consumidor en las vistas de `with_options`. | Reabrir tras interrupción, anexar, compactar y volver a abrir. Dos escritores conservan todos los eventos dentro de la ventana. Cancelar o cerrar libera exactamente los recursos adquiridos. |
| 2 · fase 5 | Delimitar conflictos de transacción en SQLite y compartir la decisión semántica de mutación entre motores. | Datos, índices y eventos concuerdan al fallar antes o después del commit. Se distingue conflicto sobre la misma fila, escritura independiente y espera del único escritor SQLite. El SDK recibe el código y la etiqueta del caso correspondiente. |
| 3 · fase 6 | Corregir resultados de agregación, orden BSON y distancias usando el corpus por dialecto. Después, reducir el trabajo de `distinct`, de las tres ventanas y del conteo estimado. | Igualdad con el servidor en el corpus. Las ventanas recorren cada partición una vez por salida, el coste ordinario de `distinct` crece con las claves observadas y el conteo evita la lista completa de IDs. |
| 4 · fase 6 | Extraer del cursor una etapa que entrega filas al recibirlas y otra que necesita consumir su entrada. Medir aparte sort externo, spool de grupos y spill genérico. | Medir primera fila, pico de memoria, bytes temporales y limpieza tras cierre anticipado. Conservar la fase del error y los plazos, también en pipelines con metadata de Search. |
| 5 · fase 7 | Separar tipos y utilidades compartidos de API y wire. Reducir callbacks SQLite por responsabilidad. Atender la carga de dependencias del cliente, `explain` y la materialización de Search. | Conservar imports públicos, SPI v2, UUID y fixtures persistidas. Comparar frío y caliente, y medir recall vectorial contra búsqueda exhaustiva con corpus y consultas idénticos. |

Las 360 subpruebas fallidas se concentran en 30 casos de opciones de
escritura repetidos en doce combinaciones. El focal de perfilado directo
pasó en `371405a5` y falló en el wheel por registrar dos veces el mismo
comentario. El caso SQLite de dos vecinos vectoriales con filtro devolvió
99 y 97 en la suite y pasó al repetirlo aislado tanto sobre la base como
sobre el wheel. Queda por determinar la causa de esa variación.

### Costes que aún requieren una medida propia

- **Planificación e índices, fases 4 y 6.** El caso de igualdad multikey de
  texto y la reapertura ya tienen contadores. Para rangos, índices compuestos,
  `$lookup`, sort y limit faltan filas visitadas, plan SQL efectivo, fan-out
  por escritura, bytes de fichero/WAL y equivalencia con residual por dialecto.
  Esas medidas deciden si compensa cambiar la codificación persistida.
- **CRUD y snapshots, fases 3, 5 y 6.** Medir el lookup fallido, la liberación
  al interrumpir una lectura, las adquisiciones en escrituras múltiples y la
  retención de versiones con transacciones largas. Incluir collation y error
  intermedio para verificar qué documentos se modificaron.
- **CPU, copias y memoria, fases 6 y 7.** Contar preparación de filtros por
  operación, compilación por etapa, recorridos BSON, copias en Memory y locks
  por nodo. Medir pico de memoria y bytes temporales antes de sustituir las
  estructuras persistentes o elevar límites de agregación.
- **Search, fase 7.** Además del límite vectorial observado, quedan la
  recompilación textual, matching, scoring y highlight de consultas anidadas,
  las invalidaciones y el coste con filtros o sesión. Un índice aproximado
  se evalúa por vecinos recuperados, latencia y memoria en el mismo corpus.
- **Fachada, wire y distribución, fases 5 y 7.** Medir hilos y sockets al
  abandonar un cursor, latencia del loop, checksum y espera de pool bajo
  carga. Separar carga en memoria, tiempo del primer uso y tamaño instalado
  al evaluar dependencias. El formato de extras y la retirada de capacidades
  públicas requieren una decisión explícita de producto.

## Verificación posterior al wheel de `75bce876`

El comando `insert` conserva la admisión común y registra el perfil en la
frontera que recibió la petición. El focal de opciones, perfilado y admisión
física pasó con PyMongo 4.20.2 en 254 pruebas y 3.744 subpruebas, incluidas
las 360 subpruebas wire que fallaron en el candidato intermedio.

Se repitió la alternancia entre clientes SQLite independientes con retención
128 y umbral del journal de 100 bytes. Ambos cursores leyeron los cambios y
un tercer cliente pudo reanudar desde el primer token entregado después de
cerrar los escritores. Dos procesos SQLite sobre el mismo fichero conservaron
las veinte inserciones posteriores al token inicial. Dos procesos que
publicaron directamente en el journal produjeron 64 tokens consecutivos,
sin perder identidades al compactar. Las pruebas incluyen volver a escribir
y abrir después de un último registro parcial o de un terminador perdido.

Con los datos y las tres repeticiones de la sonda de compactación, 1.024
eventos y retención 256, la coordinación entre escritores conservó las cuatro
compactaciones, los 237.548 bytes de snapshot y los 360.341 bytes de log.
En macOS arm64, sin fsync, la mediana de un único escritor respecto a
`6b88fcb4` pasó de 94,03 a 151,19 ms sin observador y de 95,15 a 147,44 ms
con uno. El tiempo adicional incluye adquirir el bloqueo y comprobar la
revisión de los ficheros. El ensayo multiproceso se ejecutó en macOS.

### Conflictos WAL, transacciones numeradas y contadores de inserción

Antes de `cc6f3bba`, un cliente SQLite leía una fila, otro la modificaba
y el primero recibía un error SQLite 517 al intentar escribir. Podía
confirmar después. La colisión con ese snapshot ahora devuelve 112 y
`TransientTransactionError`. La siguiente escritura y el commit devuelven 251.
Se probó con update, replacement y delete, índice único, estado final y journal
compartido por los dos clientes. La API async y PyMongo 4.20.2 por wire repiten
el callback y leen el valor confirmado en el segundo intento. El límite
físico de escritor único todavía puede causar conflictos entre filas
independientes.

Se contrastaron comandos normales con PyMongo 4.20.2 en replica sets de un
miembro de MongoDB 7.0.26, 8.0.16 y 9.0.2. Una sesión del pool del SDK
puede reutilizar el mismo `lsid` al abrir otro contexto. Las sondas asignaron
números crecientes entre escenarios. En los tres servidores coincidieron el
código, el nombre y la presencia de la etiqueta transitoria.

| Operación sobre una sesión | Resultado verificado |
|---|---|
| Continuar o confirmar un número inferior al vigente | 225. Se conserva la transacción vigente. |
| Continuar o confirmar un número superior sin iniciarlo | 251 con etiqueta transitoria. La transacción anterior aún puede confirmar. |
| Volver a iniciar el mismo número | 117. Al iniciar un número mayor se descartan las escrituras anteriores sin confirmar. |
| Repetir commit después de confirmar | Éxito. Un intento de continuar o abortar el mismo número devuelve 256. |
| Continuar, confirmar o abortar después de abortar | 251 con etiqueta transitoria. |
| Leer con el mismo lsid sin metadatos de transacción | Se observa el estado confirmado. |
| Iniciar con `txnNumber` BSON int32 o string | 14. El tipo correcto es int64, incluido el número cero. |

La prueba de solapamiento retiene en el motor una petición de escritura y
encola otra con el mismo lsid. Un tercer comando con otro lsid puede terminar
mientras espera el segundo. El caso verifica el contenido tras reemplazar la
transacción y confirmar el número más reciente. Estas pruebas conciernen
a la identidad y al resultado de la transacción. No acreditan la deduplicación
de todas las escrituras reintentables por número de sentencia.

En los mismos tres servidores, `serverStatus.opcounters.insert` aumentó en
3 para tres inserciones correctas, en 2 para un lote ordenado detenido por
un duplicado en segunda posición, en 3 para el mismo patrón sin ordenar y en
1 para un único duplicado. Las rutas de colección, comando y SDK repiten
estos cuatro casos en Memory y SQLite. El perfilado conserva un registro por
comando físico. En el árbol de `62b24d44` la suite de unidad e integración
wire pasó con 2.778 pruebas y 134 subpruebas.

### Vistas SQLite y propiedad de los cursores wire

El wheel de `cef1b5a0` terminó con 65.594 pruebas pasadas, 15.025 subpruebas
pasadas, 1.136 omitidas y dos fallos. Uno afectaba a los contadores de insert.
El otro exigía un vecino exacto a una búsqueda aproximada. El focal de
`06b9c72d` comprueba el orden y las copias de los candidatos seleccionados,
incluido el caso en que el índice omite el mejor vecino global. En SQLite se
reprodujo además un error independiente con dos clientes. Tras insertar el
vector que debía encabezar el resultado, el primer cliente devolvía [2, 1]
en vez de [3, 2]. En `5ee81b64` la búsqueda y la puntuación usan la misma
vista y la caché detecta commits de otra conexión.

En `c9d275a2` cada transacción explícita en un fichero SQLite dispone de su
propia conexión WAL y sus propias cachés. El escritor puede cambiar documentos
y crear un índice mientras una segunda sesión del mismo cliente consulta la
versión anterior. Tras commit, la lectura ordinaria ve los cambios y el lector
conserva su vista hasta terminar. Se comprobaron también abort, conflicto en
la misma fila, cierre con dos sesiones activas, reapertura y acceso desde
PyMongo 4.20.2 por un único proxy. SQLite en memoria conserva su conexión
única. Persistir dos escrituras simultáneas sobre filas independientes sigue
requiriendo resolver la exclusión física de escritores.

Se midió una alternativa que copiaba todo el fichero al abrir cada snapshot.
En macOS arm64, CPython 3.14.5 y SQLite 3.53.4 se cargaron documentos con un
campo de texto de 1.024 bytes y se hicieron cinco repeticiones por tamaño.
Los tiempos son medianas. La copia se midió después de fijar la lectura y se
comprobó el número de documentos de destino.

| Filas | Abrir transacción y leer una fila, ms | Copiar a SQLite en memoria, ms | Bytes de páginas copiadas |
|---:|---:|---:|---:|
| 200 | 0,430 | 0,148 | 516.096 |
| 800 | 0,388 | 0,487 | 1.609.728 |
| 3.200 | 0,351 | 1,667 | 6.094.848 |
| 12.800 | 0,462 | 8,865 | 23.994.368 |

En `396d9f34` el cursor wire recuerda el número de transacción que lo abrió.
Se contrastaron catorce secuencias por servidor con el SDK 4.20.2 en replica
sets 7.0.26, 8.0.16 y 9.0.2. Se usó un timeout de socket. El timeout global
del SDK añade maxTimeMS al comando manual y los tres servidores rechazan esa
opción en getMore sobre un cursor ordinario.

| Petición getMore | Código y efecto observados |
|---|---|
| Sin txnNumber sobre un cursor transaccional | 50740. La sesión propietaria puede continuar en el mismo punto. |
| Número anterior o futuro sin iniciar | 225 o 251 respectivamente. La transacción vigente puede continuar. |
| Dentro de una transacción con un cursor ordinario o de otra transacción | 50739 o 50741. La transacción que intentó consumirlo se aborta. |
| ID desconocido | 43 CursorNotFound. Dentro de una transacción, el commit posterior devuelve 251. |
| Número ya confirmado o abortado | 256 o 251 respectivamente. |

El focal PyMongo de Memory y SQLite comprueba la siguiente página válida y
la reversión de la escritura preparada antes de un getMore rechazado. La
suite de unidad e integración wire pasó con 2.781 pruebas y 134 subpruebas.

### Decisión común de mutación y coste de un no-op

La suite completa del wheel `06b9c72d` pasó con PyMongo 4.20.2 y dos workers.
El resultado fue de 65.611 pruebas pasadas, 15.025 subpruebas pasadas y
1.136 omitidas en 18 min 10 s. Las correcciones siguientes de transacciones y
cursores requieren una ejecución sobre su propio candidato.

MongoDB 7.0.26, 8.0.16 y 9.0.2 aceptaron un modificador, un pipeline y un
replacement idéntico sobre una fila inválida insertada con bypass. En strict
y moderate coincidieron una fila y cero modificaciones. Cambiarla a un valor
distinto también inválido devolvió 121 en strict y modificó la fila en
moderate. Los tres replica sets permitieron además confirmar una actualización
sin cambios en un snapshot cuando otro escritor ya había modificado esa fila.
La imagen final conservó la escritura externa.

En `42545591` los dos motores derivan la imagen modificada, el indicador de
cambio, la descripción y la imagen de upsert mediante las mismas funciones.
Cada motor conserva la admisión física, el rollback, las comprobaciones de
índices y la entrega de cambios. El focal de la fila inválida comprueba
valores leídos por índice y eventos finales en ambos motores y tres dialectos.

En Memory, para 50 actualizaciones sin cambios por muestra, se pasó de 50
escrituras de registro y 100 llamadas a mantenimiento de índices a cero de
ambas. Se crearon N documentos con identificador y valor enteros y un índice
único en el valor. La mediana de tres series en milisegundos para N igual a
200, 800 y 3.200 pasó respectivamente de 11,52 a 8,07, de 11,55 a 8,02 y
de 12,19 a 7,71. El focal de coste intercepta la escritura física y el
mantenimiento de índices, y comprueba el aislamiento de la imagen devuelta
por findOneAndUpdate al modificarla el consumidor.

Se contaron también los hilos Python adicionales en 48 procesos independientes.
Se cruzaron API sync y async, Memory y SQLite en fichero, con y sin observador,
y con historial volátil o journal en disco. Hubo tres repeticiones por
combinación. La prueba hizo CRUD, abrió una vista con with_options, consumió
un evento en las variantes con observador y cerró ambos clientes. Memory no
retuvo hilos adicionales en las fases observadas. SQLite conservó un worker
del pool compartido de proceso después del último cierre. Con historial
volátil hubo además un hilo de heartbeat de registro durante el uso que
desapareció al cerrar el último cliente. Con el journal durable solo se
observó el worker. Estos recuentos corresponden a operaciones secuenciales
y excluyen hilos nativos que threading.enumerate no registra.

En `579215bb` la escritura ordinaria en un fichero ocupado por otra sesión del
mismo motor espera antes de seleccionar o modificar filas. Antes, una prueba
con busy_timeout de 350 ms retenía el lock del motor durante la espera física.
La sesión propietaria tampoco podía confirmar y la escritura sobre otra fila
fallaba con SQLITE_BUSY. Ahora puede continuar el propietario, incluso con
un único worker. La escritura en espera se reanuda después del commit o del
abort. Cancelarla mientras espera conserva el contenido original y al agotar
el timeout devuelve 112 sin etiqueta transaccional a la operación ordinaria.
El focal comprueba el estado final de ambas filas. La prueba ampliada de
unidad e integración SQLite pasó con 755 pruebas y 36 subpruebas.

Se acordó conservar un único escritor físico por fichero. En MongoDB dos
transacciones sobre filas independientes pueden confirmar en cualquier orden.
En SQLite la segunda escritura efectiva depende de que la primera libere
el fichero. Para una transacción explícita que encuentra contención procede
el reintento completo. El comportamiento de una escritura ordinaria en espera
y el de los lectores se describen en el [contrato del motor](storage-engines.md#concurrencia-de-escritura-en-un-fichero-sqlite).

## Agregación y lecturas después de las correcciones

Los contrastes se hicieron con PyMongo 4.20.2 y procesos independientes de
MongoDB 7.0.26, 8.0.16 y 9.0.2. Se repitió el corpus en Memory y SQLite en
los tres dialectos.

- En `2d49bebe`, una clave escalar ausente de `$group` forma el grupo null.
  Una clave con un solo nombre conserva ese nombre y materializa null. En
  una clave compuesta se omite cada campo ausente. El focal ampliado de
  agrupación pasó con 17.880 pruebas y 336 omisiones.
- En `bde48f3b`, la etapa `$set` modifica los campos hijos y conserva sus
  hermanos, también dentro de arrays anidados. Un objeto vacío o devuelto por
  `$literal` reemplaza el valor. La actualización clásica sigue reemplazando el
  subdocumento. En el camino con metadata, tres elementos de array reciben
  exactamente tres evaluaciones de `$rand`.
- En `f22d9198`, `$fill` usa las mismas ventanas que `$setWindowFields`. Entre
  coordenadas 0 y 10 con valores 0 y 10, la coordenada 1 recibe 1. Se probaron
  orden descendente, fechas y decimales en el eje, extremos ausentes y
  duplicados por partición. Una fecha como valor da error 14. En `768e25e7`
  la media móvil conserva precisión decimal y omite entradas no numéricas.
  Las 75 combinaciones de valores, operadores y ejes coincidieron con los
  tres servidores. Otro corpus comprobó la representación decimal después
  de combinar doubles, Decimal128, ausencias y distintos pesos.
- En `9f70d140`, las conversiones de Decimal128 conservan anchos, truncan hacia
  cero y aplican los límites de int, long y double. En 103 de 105 combinaciones
  por motor y dialecto coincidieron valor, tipo y selección de `onError`.
  En las otras dos MongoDB puede formar una fecha BSON fuera del intervalo
  de Python y PyMongo falla al decodificarla con sus opciones predeterminadas.
  MongoEco llega al límite al construir el datetime y entra en `onError`.
- En `93a7bb83`, una ruta con doubles etiquetados requiere comparación BSON
  para rangos y orden. El conteo SQL exacto de `v > 0` omitía infinito
  positivo. Se reprodujo también un falso negativo al reutilizar la decisión
  cacheada después de una escritura de otro cliente. La regresión comprueba
  conteo, orden y límite, modificación, y reapertura con y sin índice.
- En `9857ca44`, el hash elige qué candidatos comparar en `distinct` y la
  igualdad BSON decide si conservar el primero. Sobre un corpus con números,
  binarios, JS con scope, Regex, documentos y arrays hubo 22 clases de igualdad
  y 20 con collation inglesa de fuerza 1 en todos los motores. SQLite escogió
  el infinito decimal y el servidor el infinito double de la misma clase
  según el orden de entrada. El conteo estimado usa el contador de SPI v2.
  Un consumidor externo independiente devolvió tanto cero como uno.

### Trabajo en función del número de filas

CPython 3.14.5, SQLite 3.53.4 y macOS arm64. Para las ventanas se usaron
documentos con `_id = v = i`, dos particiones por paridad y tres salidas
(`$locf`, `$linearFill` y `$expMovingAvg` con N=3). En `deaa3467` cada
función recibe solo su partición. Se midió el tiempo de consumir todo el
cursor en tres repeticiones. Para las dos lecturas se midieron cinco
repeticiones con valores únicos, antes y después en el mismo equipo.
Los tiempos siguientes son medianas en milisegundos para 80 / 160 / 320 filas.

| Operación | Motor | Antes | Después |
|---|---|---|---|
| Tres ventanas | Memory | 18,03 / 65,11 / 247,92 | 2,85 / 5,12 / 9,62 |
| Tres ventanas | SQLite | 18,50 / 65,20 / 249,80 | 3,22 / 5,67 / 10,46 |
| Distinct | Memory | 10,25 / 39,20 / 156,20 | 0,95 / 1,65 / 3,04 |
| Distinct | SQLite | 10,73 / 39,93 / 157,74 | 1,34 / 2,29 / 4,10 |
| Conteo estimado | Memory | 0,43 / 0,71 / 1,29 | 0,06 / 0,06 / 0,06 |
| Conteo estimado | SQLite | 1,01 / 1,52 / 2,61 | 0,28 / 0,25 / 0,26 |

A 320 filas, cada ventana pasa de procesar 51.200 entradas a 320. En
`distinct` desaparecen las 51.040 comparaciones entre valores únicos. Si cada
entero va seguido de su double equivalente hay una comparación por pareja.
El conteo pasa de 320 IDs materializados a cero. La ruta Memory sin filtro
comprueba TTL y plazo antes de usar la longitud de la colección.

### Primera fila, memoria y temporales del cursor

En `a28f01d5` se extrajeron la transformación bajo demanda y el ciclo de vida
de la ordenación externa. Se midieron tres ejecuciones por combinación con
160 y 640 documentos, texto de 96 bytes, umbral de spill de 32 documentos y
batch de una fila. Se abrió el cursor, se leyó una fila y se cerró. El pico
de memoria Python es el de tracemalloc desde la apertura. Los bytes son la
suma de tamaños de ficheros temporales al eliminarlos. Todas las rutas
dejaron el directorio limpio.

| Ruta, 640 documentos | Primera fila Memory / SQLite (ms) | Pico Memory / SQLite (KiB) | Bytes temporales, ambos motores |
|---|---:|---:|---|
| Etapa streaming | 0,99 / 2,00 | 27 / 48 | 0 |
| Ordenación externa | 99,70 / 85,82 | 2.911 / 2.800 | 89.914 en runs |
| Agrupación de 640 claves | 258,57 / 232,37 | 4.305 / 4.244 | 193.070 en particiones y 125.222 en runs |
| Spill genérico de una ventana | 115,18 / 101,03 | 903 / 912 | 97.486 en copia y recarga del resultado |

Antes de la extracción, el volumen temporal era idéntico. En Memory la
ordenación externa tardaba 97,34 ms y en SQLite 86,27 ms. La extracción cambia
la propiedad de la ejecución y conserva el perfil de coste observado. El spill
genérico sigue requiriendo materializar el resultado. Estas cifras excluyen
asignaciones nativas de SQLite y RSS. El focal de cursor, spill, plazos y UUID
con el SDK real pasó con 316 pruebas y 46 subpruebas.

### Distancia plana y geodesia

Se conserva el contrato plano de MongoEco. Con PyMongo 4.20.2 y MongoDB
7.0.26, 8.0.16 y 9.0.2, un índice 2dsphere y cinco puntos en el ecuador,
la búsqueda GeoJSON desde cero con radio 500 devolvió el origen y los puntos
a ±0,001 grados. En Memory y SQLite, para los tres dialectos, devolvió también
los situados a 9 y −179,999 grados. Desde +179,999 grados la búsqueda nativa
devolvió únicamente el punto al otro lado del antimeridiano. El resultado
local conservó los cinco. En la sonda local sin sort, find recorrió los puntos
en orden de inserción. Ese orden físico queda fuera de las garantías públicas.

El agregado nativo con GeoJSON y multiplicador 2 devolvió 222,63769 metros
para el punto a 0,001 grados. Con origen legacy y búsqueda esférica devolvió
0,000034906585 radianes una vez aplicado el multiplicador. El agregado local
ordenó por distancia plana, en unidades de la entrada. El contrato de opciones
está en la sección geoespacial de COMPATIBILITY.md.

Una segunda sonda con un punto a cada lado del origen, un LineString y un
Polygon, todos con altitud, devolvió cuatro resultados en los tres servidores.
En las seis combinaciones locales fallaba al desempaquetar coordenadas con Z.
El cambio `92dff2fe` conserva X e Y para el cálculo y compara identificadores
BSON en los empates. La prueba comprueba distancias locales de 1, 1, 2 y 3
para identificadores enteros y de texto.

## Fronteras, dependencias y coste de uso

### Qué se construye en una consulta vectorial

Los dos motores recibieron el mismo corpus y diez consultas, con componentes
uniformes en [−1, 1], semilla 741, similitud coseno, ocho candidatos y ocho
resultados. La referencia ordena exhaustivamente todos los productos escalares
normalizados en doble precisión. Cada combinación arrancó en un proceso nuevo
de CPython 3.14.5 en macOS arm64. La construcción física es diferida. Se cronometró
el constructor dentro de la primera consulta, por separado del alta del índice
y de una segunda consulta idéntica. El RSS máximo incluye el intérprete, el
corpus y las extensiones nativas. La columna inicial es una ejecución de
`9f70d140`. La final es la mediana de tres procesos con `0a5003bc`.

| Motor y corpus | Construcción física (ms) | Primera consulta (ms) | Segunda consulta (ms) | RSS máximo del proceso (MiB) |
|---|---:|---:|---:|---:|
| Memory, 256 × 32 | 28,50 → 5,49 | 56,11 → 13,77 | 1,35 → 1,13 | 93,0 → 78,6 |
| SQLite, 256 × 32 | 23,94 → 7,37 | 27,57 → 10,83 | 1,72 → 1,56 | 87,5 → 79,2 |
| Memory, 200 × 1.536 | 1.459,91 → 161,12 | 1.719,53 → 384,37 | 1.683,34 → 19,01 | 705,0 → 141,0 |
| SQLite, 200 × 1.536 | 847,08 → 184,26 | 923,62 → 255,65 | 28,47 → 28,12 | 274,3 → 126,9 |

El alta lógica tardó entre 0,17 y 0,42 ms en las mediciones iniciales. Ambos
motores ahora conservan entradas del prefiltro para valores escalares de nivel
superior que este puede utilizar. Las 307.200 coordenadas distintas del caso
grande generaban 307.200 entradas escalares inútiles. Ahora generan cero.
Los filtros por coordenada, arrays mezclados con escalares y campos anidados
siguen evaluándose sobre el documento antes de seleccionar resultados.

En el caso grande, dos consultas en Memory producían dos fallos de caché y
dos rechazos. Ahora producen un fallo y un acierto. La entrada ocupa
11.386.515 bytes según el propio estimador y se conserva el límite de 32 MiB.
La entrada pequeña pasó de 7.824.503 a 601.903 bytes. USearch informó de
16.782.952 bytes para su índice nativo en esta configuración. Se recuperaron
80 de 80 vecinos en cada combinación de esta sonda. Una ejecución histórica
de SQLite había obtenido 77 de 80. La estabilidad puntual del resultado no
establece un mínimo de recall para el índice aproximado.

### Importación, explain y BSON de respuesta

En cinco procesos por variante con SDK, importar la raíz tardó 1,42 ms tanto
antes como después, y cargar el cliente y Memory pasó de 251,72 a 218,51 ms.
Tras abrir el cliente, insertar y leer por identidad pasó de 0,65 a 0,63 ms.
El explain frío pasó de 216,30 a 173,51 ms. El siguiente explain pasó de 69,26
a 0,33 ms. Antes del primer explain, el cliente ya utiliza NumPy, Shapely y el
SDK instalado. CXP y jsonschema se cargan al solicitar el informe. La referencia
del catálogo, los veredictos y los metadatos devueltos en cada respuesta se
pueden modificar sin contaminar las siguientes.

Se midieron siete codificaciones de una respuesta de 320 filas. Con tres
subdocumentos por fila, int32, int64, double, Decimal128, binarios, UUID,
referencias, código con scope y undefined, la mediana pasó de 9,48 a 8,84 ms.
El pico de asignaciones Python bajó de 1.011.683 a 912.661 bytes. Los
131.124 bytes BSON dieron el mismo SHA-256 en las dos implementaciones. En el
juego escalar de 16.866 bytes también coincidió el hash y la mediana bajó de
1,02 a 0,22 ms. Las pruebas de comparación independiente con el SDK cubren
orden, anchos, subtipos, clases de documento, callbacks y mutación posterior.

### Trabajo residual que condiciona próximos cambios

| Área y fase | Resultado y decisión |
|---|---|
| Planificación SQLite · 4 y 6 | Se cruzaron 200 y 800 filas, los tres dialectos y tres configuraciones (sin índice secundario, con índices y con fallback forzado). Las seis consultas devolvieron los mismos resultados en las tres configuraciones de cada dialecto. Con 800 filas en 7.0, las medianas en ese orden fueron 3,50 / 4,02 / 3,37 ms para rango, sort, skip y limit, y 3,87 / 4,56 / 4,70 ms para filtro compuesto y sort. El plan indexado del primer caso consumió unas 114.200 instrucciones SQLite. El fallback consumió unas 17.700 y además ejecutó el filtro en Python. Ampliar el pushdown o migrar a claves binarias ordenables necesita evidencia por forma de consulta. |
| Planificación residual · 4 | En las mismas condiciones, `$mod` dio 6,08 / 6,21 / 5,87 ms, regex 5,98 / 6,20 / 5,91 ms, multikey textual 1,88 / 1,85 / 6,73 ms y `$lookup` 4,33 / 4,61 / 5,65 ms. El join restringía a 30 filas externas y tenía ocho claves foráneas. La sonda con ambas colecciones en crecimiento se detalla a continuación. En 9.0 se conserva el fallback de los planes sin equivalencia demostrada. |
| Índices, TTL y mutación · 3–5 | Con 800 filas, un insert pasó de 26 a 43 sentencias al añadir los índices de la sonda. Se observaron dos inserciones en las entradas escalares y tres en las multikey. El fichero y el WAL reutilizaron espacio en ese único insert. Para dimensionar almacenamiento se usan las medidas de construcción y reapertura de las fases 3 y 4. TTL parcial, identidad, revalidación y backfill tienen controles de trabajo y de resultados. |
| Lectura puntual y CRUD múltiple · 3, 5 y 6 | En SQLite, `find_one` sobre una identidad numérica presente decodificó una fila. Una identidad ausente activó también el fallback y decodificó 200 y 800 filas en sendas colecciones. La consulta de cinco IDs existentes decodificó cinco en ambos tamaños. Eliminar el fallback general requiere distinguir ausencia demostrada de un selector que aún puede coincidir, incluidos regex, filas históricas y motores externos. Para cinco IDs, update y delete hicieron cinco unidades físicas cada uno, seis compilaciones y diez decodificaciones por operación. Se mantienen los límites de atomicidad por documento y el prefijo confirmado. |
| Agregación, memoria y CPU · 6 | Se corrigió el coste cuadrático medido en las tres ventanas y se separó el drenaje streaming de la ordenación externa. Sort, group y spill genérico tienen cifras de primera fila, disco y asignaciones arriba. El límite configurable de documentos y la relectura completa del spill genérico siguen siendo límites operativos. Su sustitución necesita un contrato de memoria y algoritmos específicos por etapa. |
| Search textual · 7 | Con 16 documentos, una hoja textual, ocho coincidencias, highlight y profundidades 1 / 2 / 4 / 6 en una cadena de `compound.should`, Memory llamó al matcher 32 / 56 / 128 / 232 veces. El ranking de compuestos se llamó 8 / 16 / 32 / 48 veces. Hubo dos compilaciones superiores por operación. La observación confirma recorridos repetidos. Esa cadena no demuestra coste exponencial. Se mantienen los analizadores, regex, scoring y validación de las peticiones del SPI hasta medir un árbol ramificado con sus resultados y highlights. |
| Change streams y recursos · 5 | La secuencia compartida, la recuperación durable y el cierre bajo bloqueo tienen pruebas. Se midieron reescritura del journal, sentencias del outbox y retención de hilos con y sin observadores. Se conserva el registro que permite reanudación. SQLite en fichero mantiene un solo escritor físico. |
| Memory, copias y cachés · 3, 5 y 7 | Los índices de identidad y la retención vectorial tienen medidas de memoria, además de pruebas de snapshot, invalidación y expulsión. Los cambios de respuesta BSON eliminan un recorrido de los contenedores comunes. Una sustitución global de HAMT, treaps u orden de inserción se aplaza hasta medir modificaciones aisladas con snapshots simultáneos. |
| Sync, driver y wire · 1, 5 y 7 | Se conserva el driver y se verifica el SDK por wire. `explain` transaccional devuelve 263 en los tres replica sets. Si era la primera operación, el commit da 251. Si había una operación previa, la transacción puede confirmar. El checksum CRC32C local sobre 4 KiB, 64 KiB y 1 MiB tardó 0,26 / 4,22 / 66,66 ms (cinco repeticiones). Es CPU del checksum. La sonda de concurrencia de más abajo mide tráfico normal del SDK. Quedan por aislar el coste incremental de activar checksum y la espera tras descartar el pool. |
| Distribución y controles · 7 | Se conserva SPI v2, la instalación sin SDK y los extras vigentes. Se ejecutaron dos veces los seis ejemplos en un directorio temporal. El de CXP usa declaraciones de exchange y el de Search usa UUID estándar y datetime BSON. La carga de dependencias del CRUD y el coste de los recursos de distribución se evalúan por separado. |


### Costes adicionales del candidato

* **Join con cardinalidades iguales.** Se sembraron dos colecciones SQLite con
  32, 128 y 512 filas, con una clave numérica distinta y una pareja por fila.
  Se comprobó cada pareja y se repitió la lectura tres veces por dialecto, con
  y sin índice en la clave foránea. En 7.0 sin ese índice las medianas fueron
  17,32 / 93,76 / 1.352,30 ms. Con él fueron 8,92 / 87,67 / 1.284,39 ms.
  Para 512 parejas se trazaron siete sentencias. Los dos SELECT de documentos
  leyeron cada namespace completo por el índice de colección, incluidos los
  casos con índice secundario. En 7.0 y 8.0, para 128 filas se construyeron
  **128 índices hash temporales** y se comprobaron 128 parejas. En 9.0 se
  comprobaron **16.384 parejas** por el camino residual. La siguiente mejora
  prioritaria de lectura es construir el índice una vez por etapa sobre la
  vista de la colección foránea. Debe conservar consumo bajo demanda, plazos,
  aislamiento de la sesión, límites de memoria y referencias a colecciones en
  pipelines anidados. Ampliar el plan físico a 9.0 exige probar sus reglas
  BSON por separado.
* **Tráfico normal por wire.** PyMongo 4.20.2 leyó 32 documentos en lotes de
  16, dieciséis veces por cliente, contra un proxy Memory de loopback. Un
  temporizador de 5 ms midió el retraso adicional del loop durante las
  lecturas. El máximo con documentos de 128 bytes de carga fue de 0,36 ms
  con un cliente y 1,20 ms con cuatro. Con 4 KiB fue de 0,60 y 1,42 ms.
  Las series duraron de 19 a 64 ms, con entre 4 y 11 muestras por serie.
  En las cuatro situaciones, un cursor con batch de una fila ocupó una
  entrada mientras permanecía abierto. Después del cierre explícito del
  cursor y del cliente hubo cero cursores, sesiones y conexiones en el proxy.
  La corta duración impide extrapolar percentiles de producción o resultados
  bajo abandono de sesiones. Otras verificaciones se ejecutaban en la máquina.
* **Importación y distribución.** En cinco procesos nuevos del wheel local,
  las medianas con PyMongo 4.20.2 y sin SDK fueron, respectivamente, 1,44 /
  1,44 ms para la raíz, 240,46 / 203,74 ms para el cliente con Memory, 0,76 /
  0,83 ms para el primer CRUD y 181,52 / 178,04 ms para el primer explain.
  El siguiente explain llevó 0,42 / 0,36 ms. La muestra antes/después de la
  sección anterior usó el SDK 4.19 del entorno de desarrollo. Shapely y NumPy
  se cargaron al importar el cliente en ambas instalaciones. Cuatro módulos
  de los motores importan NumPy directamente y por eso se declara el mínimo
  que ya exige Shapely en el entorno instalado. El recurso ICU de diagnósticos
  ocupa 1.267.625 bytes descomprimido y 342.507 dentro del wheel medido.

En las suites de cierre se reprodujo además una regresión de
`distinct` con un dialecto externo que define igualdad de cadenas sin
distinguir mayúsculas. MongoEco devolvía «Ada» y «ada» como dos valores.
El cambio `5a882739` conserva la primera grafía y delega la comparación en
el dialecto. La selección por clave BSON sigue activa en los tres dialectos
incorporados. La prueba de delegación de `estimated_document_count` observa
la operación de conteo del SPI. Las pruebas de declaraciones CXP inválidas
sustituyen el cargador en el módulo que lo proporciona.

La declaración directa de NumPy en `1302cbb0` y la sincronización del lock
en `dd26fd83` respetan los extras públicos. El lock anterior a este trabajo
aún reflejaba las cotas viejas de Shapely y USearch y omitía extras de
pruebas y de PCRE2 presentes en 5.2.0. El lock regenerado resuelve 78
paquetes y pasa la comprobación offline de uv. Los pins de CI se verifican
por separado.

## Tamaño del avance a main

El control de tamaño falló al integrar el saneamiento. Se reproduce con
`python scripts/check_repository_size.py --base 6417df0c --head d34c5cbb`.
El rango introdujo 23.444.906 bytes de blobs únicos frente al límite de
5.242.880 bytes por avance. La suma incluye las revisiones intermedias de
los ficheros. Git atribuye 14.294.759 bytes a rutas de `src/` y 6.112.064
bytes a `tests/`. En el árbol final, `docs/evidence` ocupaba 64.725.736
bytes, dentro de su presupuesto de 70 MiB. [Ejecución de CI](https://github.com/menudoproblema/mongoeco/actions/runs/47725474654)

Para comprobar un próximo avance a `main` antes de subirlo, actualizar la
referencia de la rama y ejecutar
`python scripts/check_repository_size.py --base origin/main --head HEAD`
sobre los commits que se van a subir. GitHub usa como base el SHA anterior
al push. El resultado histórico corresponde al rango indicado arriba.

## Correcciones sobre fc721f3b antes de 6.0

Las revisiones siguientes forman el historial local preparado para integración.
Las capturas de servidor se hicieron con PyMongo 4.20.2 y procesos locales de
MongoDB 7.0.43, 8.0.32 y 9.0.2. El corpus diferencial conserva los casos y
la captura reproducible del dialecto 8.0.

| Área | Reproducción y resultado local |
|---|---|
| Transacciones | En `ecad21bd`, 15 secuencias cubren la ejecución de la sentencia, la admisión del comando, DDL, la operación siguiente y el commit. El focal de reintento inyecta la pérdida de respuesta antes y después del commit físico. |
| Selección y lotes | `f8327234` distingue «a1b» de «adb» en lectura, modificación y borrado. `a07effea`, `f8556277` y `a5e153e0` cubren 90 IDs con 64 parámetros, 1.001 predicados y una conexión que limita la profundidad a 10. |
| TTL y concurrencia | `f3c1d6a3` conserva la propiedad del escritor después de una mutación sin filas. `62766f88` permite leer durante la contención por TTL. `e3ac80ec` evita el 112 espurio tras una purga concurrente. En `4ba6aa6c`, cuatro clientes Memory aplican 200 incrementos a cada uno de 300 documentos. |
| Fachada y agregación | `8579591e` coincide con las 19 observaciones nativas de resultados y efectos de `w=0`. `f734114e` cubre el lenguaje local de `$where`. `265f56dd` conserva los extremos de fecha BSON, los ausentes y la validación de ventanas vacías. `4c3ecc6d` corrige el consumo directo del cursor con `next`. |
| Trabajo de SQLite | `1a4a11b5` reduce de tres a uno los escaneos de tipos al abrir tres cursores sobre una vista reutilizable. `f3ad3bf7` usa un parámetro para el conjunto de un `$in` escalar ancho. `677acfc3` evita consultas de catálogo y limpieza de índices por fila en lotes sin índices secundarios. `07ed6b2a` reutiliza la validación de los documentos anidados. |
| Reapertura | Un fichero escrito por 5.2 con un UUID estándar y un índice secundario único se abrió dos veces en 6.0. Se comprobó el índice, el subtipo 4, la igualdad por UUID y la identidad de las filas físicas antes y después. El focal de identidad cubre interrupción y reintento del backfill, filas antiguas y escritura externa. |

La prueba de UUID con longitudes irregulares presentó 24 fallos en el entorno
de desarrollo con PyMongo 4.19.0. Las 24 combinaciones pasaron con 4.20.2.
En la misma instalación de Python y de herramientas, seleccionar solo los
módulos del SDK 4.19.0 volvió a producir el fallo en la primera combinación.
La captura del corpus corresponde al SDK fijado en CI.

La actualización de una fila que ya contiene el valor solicitado conserva
su instantánea de lectura. En `2bbdc5da`, SQLite comprueba la disponibilidad
del escritor desde la conexión principal cuando una transacción ha intentado
una escritura sin cambiar filas. La prueba incluye un escritor externo que
termina mientras la sesión de solo lectura permanece abierta. El ensayo de
catálogo `b780a7b2` comprueba la publicación del índice en una colección nueva
y su ausencia tras abortar. El corpus de los tres servidores cubre el error
263 al crear un índice nuevo en una colección existente.

En dos pasadas de SQLite en fichero con 8.000 documentos, el primer conteo
por identidad tras abrir un cursor tuvo una mediana de 18,86 ms en 5.2,
25,12 ms en la base auditada y 0,38 ms con `edcafd54`. Los p95 fueron
19,71, 25,69 y 0,39 ms. El focal de trabajo cuenta dos deserializaciones
en tres consultas que antes deserializaban 1.200 documentos.

Con `ca8f28eb`, una conexión limitada a cuatro parámetros conserva la
selección y la ventana del cursor aunque la consulta auxiliar de tipos
necesite cinco. El test también ejerce límites de cinco, ocho y doce, con
y sin orden explícito. `259a1f1f` comprueba dos vistas cuando un escritor
externo confirma justo después de fijar la instantánea del lector.

Una reapertura interrumpida exponía dos cierres concurrentes del mismo bucle.
La traza registró al recolector de Python y al hilo auxiliar de MongoEco.
En `e13a7db2`, el intento fallido cierra el bucle y devuelve el error antes de
que el cliente pueda reintentar. Se prueba el mismo cliente desde un hilo
síncrono y desde un bucle activo. También se comprueba que el auxiliar libere
las referencias a la petición terminada y que una tarea ajena en el ejecutor
pueda seguir en curso cuando el cliente ya ha devuelto el error.
