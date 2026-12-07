# MongoEco 6.0.0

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
