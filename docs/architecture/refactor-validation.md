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
