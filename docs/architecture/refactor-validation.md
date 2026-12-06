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
| Memory, colección | 11,7 → 11,8 | 23,5 → 23,8 | 49,8 → 50,2 |
| Memory, comando | 75,0 → 11,6 | 256,2 → 23,5 | 911,9 → 49,3 |
| Memory, wire | 77,9 → 11,2 | 250,6 → 23,1 | 895,7 → 47,1 |
| SQLite, colección | 24,3 → 24,8 | 48,2 → 49,3 | 94,1 → 101,3 |
| SQLite, comando | 213,0 → 25,3 | 656,2 → 51,5 | 2.353,9 → 101,1 |
| SQLite, wire | 212,7 → 26,2 | 664,0 → 49,6 | 2.328,0 → 99,1 |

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
