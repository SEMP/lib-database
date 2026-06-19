# lib-database — Documentación del proyecto

## 1. Rol en SAMR2

Librería de **utilidades de base de datos** del sistema SAMR2 — abstracción de
conexión/pooling JDBC, motores de BD, mapeo tipado de filas/esquemas y builders de
consultas. Es una reescritura SAMR2 de la utilidad equivalente de SAMR1. Coordenada
Maven: `py.com.semp:lib.database` — **sin consumidores Maven verificados** en el
workspace (ver §5).

## 2. Stack / tecnologías

- **Java 17**, proyecto **modular (JPMS)** — tiene `module-info.java`.
- **Maven.** Coordenada `py.com.semp:lib.database:2.1.1` (packaging `jar`,
  `<name>lib-database</name>`). Nota: va una versión por detrás de `lib.socket` /
  `lib.utilidades` (2.1.2).
- Plugins: `maven-compiler-plugin` 3.13.0, `maven-surefire-plugin` 3.2.5.
- `module-info.java` (módulo `lib_database`): `requires transitive java.sql;` y
  `requires transitive lib_utilidades;`. Exporta `configuration`, `connection`,
  `utilities`, `data` (NO exporta `internal`).
- **Sin pool externo declarado** (HikariCP, etc.): el pooling es interno
  (`DatabaseConnectionManager`). El driver JDBC es externo (p. ej. PostgreSQL).
- Licencia **MIT**. Remote en **GitHub público** (`git@github.com:SEMP/lib-database.git`).

## 3. Estructura del repo

El `pom.xml` está **anidado** en `lib_database/pom.xml` (no en la raíz del repo).
Código en `lib_database/src/main/java/py/com/semp/lib/database/`, recursos en
`lib_database/src/main/resources/`.

Paquetes:

- `configuration` — `DatabaseConfiguration`, `Values`
- `connection` — `DatabaseConnection`, `DatabaseConnectionManager` (pooling),
  `DatabaseEngine` (enum de motores/drivers), `Database`
- `data` — `TypedSchema`, `TypedRowLite` (mapeo tipado)
- `utilities` — `DatabaseBuilders`, `DBUtils`
- `internal` (no exportado) — `Messages`, `MessageUtil`, `package-info`

Recursos i18n en `lib_database/src/main/resources/py/com/semp/lib/database/`:
`messages.properties` (+ `_en`, `_es`).

**No existe `src/test`** — el repo no tiene tests.

## 4. Build, ejecución y tests

Es una **librería** (no se ejecuta).

- **Build:** `mvn -f lib_database/pom.xml package`.
- **Tests:** No aplica — no hay `src/test/java` ni dependencia de test en el `pom.xml`.
- **Uso downstream:** declarar `py.com.semp:lib.database` (y `lib.utilidades`) como
  dependencia Maven, o agregar el jar al module-path del consumidor.

## 5. Dependencias e integraciones

- **Depende de** `py.com.semp:lib.utilidades` (`requires transitive`) y de `java.sql`.
- **Consumidores Maven SAMR2:** **ninguno verificado.** En
  `samr2-adq/local-maven-repo/` no existe artefacto `*database*`, y ningún `pom.xml`
  del adq referencia `lib.database`.
- **Único consumidor en el workspace (legado SAMR1):** `samr1-carga-masiva/pom.xml`
  lo declara con una coordenada **distinta**: `groupId py.com.lib.database`,
  `artifactId lib_database`, `version 3`.
- **Origen:** reescritura SAMR2 (GitHub público).

## 6. Ramas y versionado

- Rama principal: `main` — **ya contiene la migración a Maven** (la rama
  `feat/migracion-maven` fue fusionada). No hay `master`.
- **No hay archivos `version-*.txt`.** La versión vive en el `pom.xml` (`2.1.1`).

## 7. Gotchas / notas conocidas

- **ResourceBundle / path dotted — esta lib AÚN usa la forma con `/`.**
  `Values.Constants.MESSAGES_PATH = "/py/com/semp/lib/database/"` (con `/` inicial),
  que es justo el patrón que rompe en classpath (Spring Boot `JarLauncher`) descrito
  en la memoria `samr2-agent/memorias/resourcebundle-jpms-classpath-gotcha.md`
  (AB#42116). A diferencia de `lib-socket`/`lib-utilidades`, **acá el fix dotted no
  se aplicó**. Riesgo bajo hoy porque no hay consumidor Maven SAMR2, pero corregir si
  alguna vez se consume desde un fat-jar Spring Boot.
- **No hay `README.md`** ni tests en el repo.
- **Secretos:** `DatabaseConfiguration#loadFromEnvironment()` lee variables de
  entorno `databaseURL`, `databaseUserName`, `databasePassword`, `databaseEngine`,
  `connectionTimeoutSeconds`. Nunca commitear credenciales.
- **i18n:** claves dot-separated en minúsculas (p. ej. `database.connection.error`);
  errores envueltos en `DataAccessException`. Logging vía `lib_utilidades`.
- Mantener `module-info.java` al día al cambiar `exports`/`requires`; el paquete
  `internal` deliberadamente no se exporta.

## 8. Referencias

- `lib_database/pom.xml` — coordenadas y dependencias.
- `lib_database/src/main/java/py/com/semp/lib/database/{configuration,connection,data,utilities,internal}/`
- `lib_database/src/main/resources/py/com/semp/lib/database/messages*.properties`
- Consumidor legado: `samr1-carga-masiva/pom.xml`.
- Canónico: `samr2-agent/CLAUDE.md`; memoria `resourcebundle-jpms-classpath-gotcha.md`.
