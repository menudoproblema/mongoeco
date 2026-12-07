# MongoEco 6.0.0

Search conserva `contractVersion="search-v1"` y retira las seis deprecaciones anunciadas en 4.5.0. Los pasajes se proyectan con `$meta`, los collectors de `$searchMeta` entregan recuentos y facets y las trazas ejecutadas exigen contexto y snapshot. El catálogo CXP pasa a `org.mongoeco:mongodb@3.0.0`. [Ejemplos de migración](migrating-to-6.0.md#search-en-60)

MongoEco 6.0.0 sustituye los predicados Python de `$where` por un intérprete
local acotado. La guía incluye un ejemplo de actualización y explica cuándo
puede esperar una escritura en un fichero SQLite. [Migración desde 5.2](migrating-to-6.0.md)

Las inserciones múltiples por colección, comando y wire comparten la admisión
por lotes. Se corrigen la comprobación del tamaño BSON de la imagen persistida,
el aborto transaccional tras una clave duplicada y la comparación de valores
en `distinct` con dialectos externos. Los índices SQLite, las ventanas de
agregación y la construcción de índices vectoriales reducen el trabajo
repetido. [Changelog](../CHANGELOG.md#600---2026-12-07) · [Mediciones por fase](architecture/refactor-validation.md)

La versión conserva el contrato UUID de 5.2, el SPI v2 para motores externos y
las distancias planas en consultas geoespaciales locales. El perfil PyMongo
4.20 se verifica con el SDK 4.20.2. [Compatibilidad](../COMPATIBILITY.md)

Una actualización que falla durante una transacción puede revertir las
escrituras anteriores. Las escrituras sin confirmación respetan la política
heredada de la colección. La guía muestra cómo adaptar el acceso a
`modified_count` y cómo reintentar un commit de resultado incierto.
[Transacciones y resultados de escritura](migrating-to-6.0.md#transacciones-y-resultados-de-escritura)

SQLite respeta el límite efectivo de parámetros en lotes y filtros, y
preserva las secuencias de escape en `$elemMatch`. Las lecturas TTL pueden
continuar mientras otro cliente mantiene el escritor WAL. Se conservan las
fechas BSON en cálculos intermedios incluso fuera del rango de `datetime`.

En SQLite, `count_documents({"_id": 7})` aprovecha el índice de identidad
BSON desde el primer conteo. Las claves antiguas y las posibles colisiones
se comprueban con la igualdad de la colección (`edcafd54`). En agregación,
`$push` y `$addToSet` omiten un valor ausente y conservan un nulo explícito.
Una expresión `$$REMOVE` produce un valor ausente en ambos acumuladores
(`5f3e87bc`).
