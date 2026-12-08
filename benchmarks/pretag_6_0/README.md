# SQLite antes de MongoEco 6.0

El primer Search textual después de reabrir el fichero conserva un único hit y reduce de 8.001 a 1 las visitas y decodificaciones de documentos. El conteo por identidad conserva el acceso de 6.0 a una fila o a ninguna. La prioridad de rendimiento pendiente es la pertenencia de 400 valores con orden, filtro adicional, floats o campos ausentes. En las cuatro variantes el candidato decodifica los 8.000 documentos, como la base de 6.0.

## Revisiones y alcance

| Serie | Commit | Árbol Git de `src/` |
|---|---|---|
| `v52` | `28c317a020f48b412d964cc88d407812d31cd21d` | `e032845e9dc04629373fda4f349db10147437c70` |
| `base60` | `51556e6185da389e9aaf3e0915d408cd46290348` | `c03e8e238e545ea0009582f4fdc472f2aea80b91` |
| `enmienda` | `138827b2b60f29d817e0a623672c207708fbfb30` | `cda84a975abe7d7a5405cb763f4614f2ed9e7278` |

Cada observación corresponde a macOS 15.6 arm64, Apple M4 Max con 16 núcleos y 128 GB de memoria, Python 3.14.5 y SQLite 3.53.4. Las siete dependencias directas fueron CXP 5.0.0, msgspec 0.21.1, NumPy 2.5.1, USearch 2.25.3, Shapely 2.1.2, PyUCA 1.2 y rpds-py 2026.6.3. El mismo intérprete cargó por separado el código de cada revisión.

Se midieron siete rondas por revisión y 33 escenarios por ronda. Se alternaron las revisiones rotando su orden. Tras el cambio final del presupuesto SQL se repitieron las rondas afectadas en dos bloques de rotación con solapamiento temporal. El sistema también ejecutaba trabajo de validación. Los tiempos sirven para comparar estos recorridos en este equipo; las visitas, los planes y las cardinalidades permiten investigar diferencias cuando varía la carga del equipo. Las siete muestras preliminares de cada referencia, tomadas con la receta inicial, sirven de contraste independiente. Los tiempos del CSV proceden de la serie alternada.

## Resultados

La tabla muestra mediana / p95 de consumo completo en milisegundos. Con siete observaciones el p95 de rango más cercano es el máximo observado. Los CSV conservan las muestras por ronda, la primera fila cuando existe un cursor y las dos temperaturas. Un caso sin coincidencias mide hasta certificar el final del cursor.

| Operación | Estado | 5.2 | Base 6.0 | Enmienda |
|---|---|---:|---:|---:|
| Cursor por identidad presente | Caliente | 37,57 / 44,18 | 37,89 / 43,34 | 36,72 / 40,74 |
| Cursor por identidad ausente | Caliente | 38,39 / 45,72 | 37,41 / 43,13 | 37,42 / 40,56 |
| find_one por identidad presente | Caliente | 0,70 / 0,85 | 0,66 / 0,74 | 0,63 / 0,85 |
| find_one por identidad ausente | Caliente | 89,69 / 100,56 | 27,88 / 32,19 | 27,30 / 31,79 |
| Conteo por identidad presente | Frío | 42,82 / 47,99 | 1,47 / 1,81 | 1,02 / 1,23 |
| Conteo por identidad ausente | Frío | 41,13 / 48,80 | 1,40 / 2,01 | 0,97 / 1,03 |
| $in entero, 15 valores | Caliente | 33,53 / 39,43 | 33,52 / 39,39 | 34,64 / 37,65 |
| $in entero, 16 valores | Caliente | 36,40 / 42,54 | 6,13 / 6,85 | 6,12 / 6,94 |
| $in entero, 20 valores | Caliente | 46,98 / 52,49 | 6,45 / 7,51 | 6,03 / 6,75 |
| $in entero, 400 valores | Caliente | 798,44 / 878,65 | 12,89 / 14,21 | 13,04 / 13,87 |
| $in, 400 con sort | Caliente | 832,99 / 900,51 | 1908,98 / 2112,99 | 1877,20 / 2086,27 |
| $in, 400 y otro predicado | Caliente | 796,66 / 885,18 | 1969,69 / 2252,40 | 1926,73 / 2043,64 |
| $in, 400 floats | Caliente | 879,40 / 993,61 | 1963,66 / 2328,55 | 2003,86 / 2278,44 |
| $in, 400 y ausencias | Caliente | 936,23 / 1026,49 | 1919,98 / 2268,39 | 2079,06 / 2381,90 |
| Primera búsqueda textual | Frío | 52,75 / 60,05 | 49,59 / 59,02 | 1,88 / 2,25 |
| Búsqueda textual repetida | Caliente | 1,60 / 1,75 | 1,51 / 1,70 | 1,40 / 1,69 |

* **FTS.** El fixture devuelve el ID 7. El plan de la base reabre y reconstruye el índice textual, decodifica toda la colección y después carga el hit. El candidato conserva el índice al reabrir el archivo. En caliente ambas versiones visitan y decodifican un documento. La traza del candidato incluye una consulta de checkpoint del consumidor, un savepoint de catálogo y comprobaciones de esquema/versión que protegen la vista de lectura. El saldo es de dos sentencias adicionales en caliente. La primera mutación de cada cliente también consulta el checkpoint una vez. Se acepta ese coste para la visibilidad transaccional y la libertad del escritor.
* **Identidad.** `find_one` con acierto y el conteo usan una búsqueda puntual. En caliente, `find` con acierto o fallo y las mutaciones con fallo recorren 8.000 documentos. En frío `find` suma 24.000 visitas a documentos en varios recorridos. El conteo con fallo hace cero visitas al objeto `documents`. Al cambiar cómo se consultan los namespaces con dos parámetros compartidos, se reprodujo el error de explain con presupuesto de cinco en `db585dce`. Los focales de cinco y ocho pasan en `138827b2`; las 66 combinaciones de caso y temperatura conservan las visitas SQL del candidato anterior.
* **Pertenencia.** Con el campo entero homogéneo y sin orden, 16, 20 y 400 valores entran en la ruta compacta con un parámetro JSON; a 15 se usa la expansión de predicados. El sort, la conjunción, el float y la falta del campo excluyen la ruta compacta. El presupuesto de expansión deriva las consultas grandes al predicado Python. Para las cuatro variantes de 400, tanto la base de 6.0 como la enmienda decodifican 8.000 documentos. Con 5.2 se decodificaban 400, 399, 400 y 396 respectivamente. El SQL aún visita documentos que el motor no materializa en Python. En el caso compacto de 400, por ejemplo, el candidato visita 8.000 entradas de documentos en caliente y decodifica 400.
* **Cardinalidad.** Todas las rondas exigieron uno o cero para acierto/fallo de identidad y un resultado en FTS. Para `$in` de longitud N se exigen N en entero, sort y float, N − 1 en conjunción y N − ceil(N/100) en el campo ausente en cada centésima fila. Los contadores se comprobaron en cada temperatura de las tres revisiones.

## Diferencias de tiempo investigadas

Con 400 valores y un 1 % de campos ausentes, la mediana caliente de la enmienda superó en un 8,3 % a la base en la serie general. En siete nuevos pares alternados restringidos a esta consulta pasó de 3.515,453 a 3.529,628 ms (+0,4 %). Se mantuvieron las 396 coincidencias, 8.000 decodificaciones, 8.000 visitas a documentos y 482 callbacks de VM. Las operaciones de 400 valores con estos predicados merecen optimización por su coste absoluto e histórico. La atribución de un 8,3 % adicional a la enmienda no se sostuvo en la repetición. [Focal alternado](focus.csv)

Para un reemplazo por identidad presente, el focal caliente pasó de 1,699 a 2,106 ms. Se hicieron 500 pares adicionales entre dos procesos residentes, cada uno con el intérprete común, su revisión y una copia del fichero. Tras un reemplazo de calentamiento por cliente, el coordinador alternó cuál ejecutaba primero cada par. Se midió dentro del proceso, alrededor de la llamada, y se verificó un documento coincidente en las 1.000 operaciones. Las medianas de pared fueron **1,699 y 1,720 ms**, los p95 **3,266 y 3,118 ms**, y las medianas de CPU **1,318 y 1,319 ms**. Se conservan diez sentencias calientes y una decodificación por llamada. Aceptamos el coste fijo documentado de la primera escritura y mantenemos seguimiento sobre el recorrido caliente. [Observaciones pareadas](replace_pairs.csv)

## Protección de lotes, rango y conteo

Estas sondas adicionales comprueban los IDs devueltos y el total persistido para 10.000 inserciones, las 200 claves del rango [4000, 4200), las diez claves en orden descendente con límite y el conteo estimado exacto sobre los 8.000 documentos del fichero. La inserción usa un fichero nuevo. Se repitieron las tres revisiones en orden rotatorio con siete muestras por operación.

| Operación | Estado | 5.2 | Base 6.0 | Enmienda |
|---|---|---:|---:|---:|
| Lote de 10.000 | Nuevo | 1845,73 / 2157,75 | 1546,19 / 1597,15 | 1493,54 / 1626,94 |
| Rango | Frío | 31,01 / 32,54 | 23,28 / 25,89 | 22,48 / 26,60 |
| Rango | Caliente | 8,76 / 9,11 | 8,71 / 10,46 | 8,72 / 10,11 |
| Rango, sort y límite | Frío | 36,01 / 38,31 | 28,49 / 31,38 | 27,22 / 30,09 |
| Rango, sort y límite | Caliente | 10,30 / 10,67 | 10,58 / 11,59 | 9,76 / 10,60 |
| Conteo estimado | Frío | 88,60 / 89,18 | 1,54 / 1,98 | 1,05 / 1,39 |
| Conteo estimado | Caliente | 83,76 / 87,71 | 0,84 / 1,11 | 0,85 / 1,27 |

## Prioridad de reapertura

1. **Alta tras 6.0.** Optimizar los cuatro `$in` amplios si se observan en cargas de aplicación. Comparar IDs y orden, números mixtos, ausencias, arrays, collation, dialectos y límites SQL efectivos. El criterio es reducir decodificaciones y latencia de primera fila y consumo completo sin perder coincidencias ni empeorar el caso compacto. La penalización frente a 5.2 ya estaba en `51556e61`.
2. **Alta tras 6.0.** Extender la búsqueda por identidad al cursor y al fallo de mutación cuando se pueda preservar la semántica BSON y las bases antiguas. Exigir visitas acotadas al aumentar el tamaño del fixture y conservar los efectos de la escritura con igualdad personalizada. El coste lineal ya aparece en las dos referencias.
3. **Vigilar el catálogo y el outbox.** Reabrir antes del tag si el primer Search vuelve a materializar la colección tras reabrir, si se bloquea un lector puro, si cambian los resultados o si las sondas muestran aumento de trabajo por documento respecto de la base 6.0. El coste fijo del checkpoint y del snapshot debe seguir separado de esas regresiones. Pruebas independientes con un escritor concurrente y reloj controlado verifican la corrección.

## Último cambio de Search y vectores con TTL

El commit `5cb17df4bbcce91eb060af7719b4c640181c6086` cambia la reutilización del índice vectorial SQLite cuando hay documentos vencidos. Los 33 escenarios generales usan un índice textual sin vectores ni TTL, y los controles usan CRUD, rango y conteo. Se repitieron los 33 escenarios en ese SHA. En las 66 combinaciones de temperatura y consulta coincidieron las cardinalidades, los planes registrados, las sentencias, las decodificaciones, los callbacks VM y las visitas de bucles SQL con la serie de `138827b2`.

La sonda vectorial separada usa 512 vectores de dos componentes, similitud coseno, 16 candidatos y límite uno. Al adelantar el reloj vencen los 16 primeros. Con el código anterior se reconstruía el índice de los 496 visibles en cada una de ocho consultas. La corrección lo construye una vez para las ocho. La mediana de las tres medianas calientes pasó de **16,277 a 2,051 ms**. El mayor p95 caliente de las tres rondas fue **17,625 / 2,417 ms** antes y después. Los escenarios sin vencidos y después de la purga construyeron una sola vez en ambas versiones. Todos devolvieron el ID esperado. La primera búsqueda sigue pagando la construcción. [Serie ANN con TTL](vector_ttl.csv) · [Prueba de invalidación de la población visible](../../tests/integration/api/test_search_ttl_snapshot.py)

## Cómo leer la evidencia

* [Mediciones de selectores y FTS](measurements.csv). `cold` es la primera operación con un cliente reabierto; la creación del cliente, la copia del fichero y el arranque de Python quedan fuera del cronómetro. `warm` es la repetición inmediata en el mismo cliente. Las cachés del sistema operativo no se vaciaron. Se cronometró sin instrumentación. Una segunda apertura recogió el número de sentencias, las llamadas al decodificador y los callbacks de progreso cada 100 instrucciones de la máquina virtual de SQLite. Un callback es una muestra de trabajo VM. Los planes muestran los detalles distintos de `EXPLAIN QUERY PLAN` de hasta ocho SELECT del recorrido frío que mencionan `documents`. La secuencia de nodos y sus repeticiones quedan fuera de ese resumen.
* [Visitas registradas por SQLite](visits.csv). Es una pasada separada con `sqlite3_stmt_scanstatus_v2` sobre el mismo código fuente de SQLite. Cuenta entradas de bucles, incluidas las repetidas. La columna `decoded` del primer CSV cuenta invocaciones del decodificador Python. Ninguna de las dos unidades equivale al número de documentos devueltos. Cuando el borrado tiene éxito se reinserta el documento para conservar el mismo estado en la repetición. Esa reinserción queda fuera del tiempo del borrado y dentro de los contadores de trabajo de ese caso.
* [Muestras de protección](controls.csv) y [receta para repetir las tres series](reproduction.md). La medición de lote comprueba 10.000 inserciones con ID entero y un array de dos elementos. Un generador distinto o índices adicionales cambian el coste. El diseño de índices, el trabajo sobre `$lookup` y la modularización de dependencias continúan en el [plan de seguimiento](../../docs/architecture/validacion-enmienda-pretag-6.0.md).
