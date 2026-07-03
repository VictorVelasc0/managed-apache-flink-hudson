# Transformar RDS en Data Lakehouse: CDC + Managed Flink + Iceberg en AWS

▶️ [Ver el demo](https://www.youtube.com/watch?v=9omLgUNXoyk&t=5s)

[Read this article in English](README.md)

Si alguna vez has trabajado en un equipo de datos, probablemente has escuchado una conversación similar a esta: "Necesitamos los datos 'X' que viven en la fuente 'A', unidos con los datos 'Y' que viven en la fuente 'B' para generar el dataset o tabla 'Z'". Suena simple, pero el problema comienza cuando esos datos viven en dos bases de datos completamente diferentes, la cantidad de ellas va aumentando, con esquemas distintos, actualizándose a velocidades diferentes, y tus usuarios quieren esa información casi al instante; ahí la cosa se complica rápidamente.

Esta es la historia de Hudson Hornet, una compañía **ficticia** dedicada tanto a la manufactura de vehículos como a su venta a través de agencias en diferentes estados. Aunque el nombre es ficticio, el problema que enfrentaron es completamente real, y lo veremos repetirse en docenas de industrias: e-commerce, fintech, logística, manufactura.

<p align="center">
  <img src="files/hudson-hornet.png" alt="hudson-hornet" width="700" />
</p>

## Contexto y Problemática

Hace algunos años, el equipo de datos de Hudson era pequeño: su misión consistía básicamente en extraer datos de `hudson_orders` (MySQL) y `hudson_manufacturing` (PostgreSQL), cargarlos en un Data Warehouse tradicional. Un ETL batch clásico, una vez al día.

Conforme la empresa creció, el ETL que tardaba 30 minutos ahora tardaba horas. Los costos del Data Warehouse se volvieron insostenibles. Y cuando llegaron los científicos de datos esperando datasets limpios, lo que encontraron fue caos: los datos estaban, pero no en el formato ni la estructura que necesitaban. Empezaron a crear sus propios extracts, y pronto el data lake estaba plagado de versiones distintas de los mismos datos, sin registro claro de cuál era la autorizada ni cómo se había construido.

Al mismo tiempo, las agencias necesitaban responder al cliente casi en tiempo real: "¿Tenemos unidades disponibles para entrega en los próximos 5 días?". Pero los datos llegaban una vez al día. Una agencia podía prometer un vehículo que ya había sido reservado hace 6 horas sin que el ETL de esa mañana lo reflejara. El equipo de datos fue presionado a correr el ETL cada 4 horas, luego más seguido. Los jobs se solapaban, generaban locks, los costos seguían creciendo, y la latencia seguía siendo inaceptable y el sistema tradicional de batch ETL + Data Warehouse había llegado a su límite.

## De qué trata este artículo (y este job)

Este artículo describe una implementación para solucionar los problemas de la empresa ficticia hudson usando una arquitectura moderna basada en eventos. En lugar de ETLs batch, usaremos Change Data Capture (CDC) para capturar cambios conforme ocurren en las bases de datos origen. Apache Flink actuará como un motor unificado que lee cambios de ambas fuentes (MySQL y PostgreSQL) en paralelo, los une, los transforma, y escribe los resultados en Apache Iceberg, un formato abierto de tabla que vive en S3 de bajo costo.

El resultado es un sistema que:

- Procesa datos con latencia de segundos, no horas
- Cuesta una fracción de lo que cuesta mantener un Data Warehouse tradicional
- Permite que data scientists accedan a un dataset unificado, versionado (time travelling), sin duplicación, con el motor SQL que más les convenga
- Es completamente transparente para los usuarios finales (ejecutan SQL estándar, como si fuera un data warehouse usando Athena)
- Puede escalar a millones de cambios por segundo y a millones de Gbs almacenados sin aumentar significativamente los costos operativos

Para Hudson Hornet específicamente, permitirá que las agencias tengan una métrica llamada `request_vehicle_availability` que les diga, en tiempo casi real, para cada modelo de vehículo, cuantas solicitudes activas tienen inventario disponible en un formato de tabla abierto que sea transparente para todos los equipos y que permita tanto a los equipos de venta vender sin comprometer existencias de vehiculos sin fabricar, a manufactura planificar mejor la producción, y a los data scientists construir modelos sobre datos frescos y confiables (y a los analistas de datos poder generar dashboards con los mismos datos que los científicos de datos usan para sus modelos).

## Algunos conceptos clave

Antes de entrar al código y la configuración, vale la pena detenerse un momento en los conceptos que hacen posible esta solución. No es necesario ser experto en cada uno de ellos para seguir este artículo, pero entender qué hace cada pieza y por qué está ahí ayuda a comprender las ventajas y desventajas de esta implementación.

<p align="center">
  <img src="files/cdc-flow.png" alt="flink-cdc" width="700" />
</p>

### Change Data Capture

Imagina que en lugar de fotografiar toda una habitación cada cierta hora para saber qué cambió, simplemente tuvieras una cámara que grabara en tiempo real cada vez que alguien mueve algo. Eso, en esencia, es Change Data Capture.

CDC es una técnica que en lugar de extraer tablas completas periódicamente, identifica y captura únicamente los cambios que ocurrieron en la base de datos desde la última lectura: los inserts, los updates, los deletes. Lo hace leyendo directamente los logs de transacciones internos de la base de datos, el `binlog` en MySQL y el WAL (Write-Ahead Log) en PostgreSQL, sin hacer consultas adicionales sobre las tablas en producción. El resultado es una captura de cambios incremental, en tiempo real, con mínimo impacto en el sistema origen (Databricks, 2025).

Lo que hace a CDC especialmente valioso en este contexto no es solo la velocidad. Es que permite conectar múltiples fuentes al mismo tiempo, cada una con su propio mecanismo de captura, y procesarlas como si fueran un flujo unificado de eventos. Apache Flink CDC soporta conectores nativos para MySQL, PostgreSQL, MongoDB, Oracle, SQL Server y varios más, todos con garantías de procesamiento exactly-once (Apache Flink CDC, s.f.).

### Streaming Architecture

Durante años, el paradigma dominante para mover datos entre sistemas fue el batch: extraer un gran volumen de registros, transformarlos, y cargarlos a un destino, todo en un proceso que se ejecuta en un horario fijo. Es predecible, pero introduce latencia por diseño. Los datos que llegaron durante el día no están disponibles hasta que el proceso nocturno termina.

La arquitectura de streaming invierte esta lógica. Los datos se procesan conforme llegan, evento por evento, sin esperar a que se acumule un lote. Esto reduce la latencia de horas a segundos o milisegundos, y además elimina la necesidad de ventanas de mantenimiento o sincronizaciones disruptivas. Para casos como el que construimos aquí, donde el valor de la información depende de su frescura, el streaming no es una mejora, es un requisito.

### Data Lakehouse

El Data Lakehouse surge como respuesta a una tensión clásica en arquitecturas de datos. Los Data Warehouses tradicionales ofrecen estructura, SQL, gobernanza y soporte transaccional, pero son costosos de escalar, rígidos ante cambios de esquema, y poco amigables para cargas de trabajo de machine learning. Los Data Lakes por su parte ofrecen almacenamiento barato y flexible en S3 o similares, pero carecen de estructura, transacciones ACID y control de versiones, lo que los convierte fácilmente en pantanos de datos difíciles de gobernar.

Un Data Lakehouse combina lo mejor de ambos mundos: almacenamiento en objetos de bajo costo con capacidades de gestión de datos propias de un warehouse, como transacciones ACID, control de esquema, versionado y acceso mediante SQL estándar. Según AWS, un lakehouse permite almacenar datos sin procesar en una variedad de formatos desde múltiples fuentes, y consumirlos tanto para análisis de business intelligence como para entrenar modelos de machine learning, desde una copia única de los datos (Amazon Web Services, s.f.).

### Apache Iceberg

Apache Iceberg es un formato de tabla abierto diseñado para trabajar con grandes volúmenes de datos analíticos almacenados en sistemas de archivos distribuidos como S3. A diferencia de simplemente guardar archivos Parquet en un bucket, Iceberg agrega una capa de metadatos que convierte esos archivos en una tabla con todas las capacidades que uno esperaría de un sistema moderno: evolución de esquema sin reescribir datos, aislamiento de lecturas y escrituras, snapshots para time travel, y soporte para múltiples escritores concurrentes (Apache Iceberg, s.f.).

Lo que lo hace relevante para esta arquitectura en particular es su compatibilidad universal. Una tabla Iceberg puede ser leída por Flink, Spark, Athena, Trino, DuckDB, Snowflake y decenas de otros motores sin ninguna conversión o duplicación. Eso significa que el mismo dataset que Flink escribe en tiempo real puede ser consultado por un analista en Athena, usado por un modelo de ML en SageMaker, o visualizado en un dashboard de QuickSight, todos viendo exactamente los mismos datos actualizados.

### Apache Flink

Apache Flink es un framework de procesamiento de streams diseñado para computaciones con estado sobre flujos de datos continuos. A diferencia de soluciones orientadas a micro-batches, Flink procesa cada evento de forma individual y mantiene estado distribuido entre sus operadores, lo que le permite ejecutar operaciones complejas como joins entre múltiples streams, agregaciones con ventanas de tiempo, y detección de patrones, todo con garantías de consistencia exactly-once incluso ante fallos (Apache Software Foundation, s.f.).

Para este proyecto, Flink actúa como el motor de procesamiento central que lee los binlogs de MySQL y el WAL de PostgreSQL de forma simultánea a través de sus conectores CDC, ejecuta el SQL de transformación que une ambas fuentes, y escribe los resultados en la tabla Iceberg. Lo relevante para el usuario es que todo esto se expresa en SQL estándar. Flink se encarga de la complejidad de coordinar dos streams heterogéneos; quien escribe la query solo piensa en el resultado que necesita.

### Amazon Managed Service for Apache Flink

Amazon Managed Service for Apache Flink es el servicio completamente administrado de AWS que permite desplegar y operar aplicaciones de Apache Flink sin gestionar servidores, clústeres ni infraestructura de procesamiento. El servicio se encarga del escalado automático, la alta disponibilidad con despliegues Multi-AZ, los checkpoints para recuperación ante fallos, y la integración nativa con servicios de AWS como S3, Glue, Secrets Manager y CloudWatch (Amazon Web Services, s.f.).

En términos prácticos, esto significa que el job que vamos a construir aquí puede desplegarse en AWS con la misma configuración que corre localmente, sin necesidad de provisionar ni operar ningún cluster de Flink. Solo se paga por los recursos que el job consume mientras está en ejecución.

---

## Implementación

El flujo de datos de alto nivel es el siguiente: los dos RDS actúan como fuentes de CDC, Flink lee los cambios de ambas, los transforma y escribe los resultados en una tabla Iceberg almacenada en S3. El Glue Catalog actúa como metastore para que Athena y otros motores puedan descubrir y consultar esa tabla.

<p align="center">
  <img src="files/flink-cdc-iceberg.png" alt="stream-to-lakehouse" width="900" />
</p>


### Prerrequisitos

Para seguir este artículo necesitas los siguientes recursos en AWS. Los pasos a continuación asumen la región `us-west-2`.

- **RDS MySQL con endpoint público**: El endpoint público facilita ejecutar los comandos DDL e inserts iniciales desde un cliente local como DBeaver. Si los queries se ejecutan desde dentro de la misma VPC, la instancia puede ser privada sin problema.
- **RDS PostgreSQL con endpoint público**: Misma consideración que MySQL.
- **Amazon Athena previamente configurado**: Con permisos para leer del catálogo de Glue y con un bucket de resultados configurado.
- **Internet Gateway en la VPC** *(solo si los queries serán ejecutados desde tu máquina local)*: Necesario para alcanzar los endpoints públicos de los RDS desde fuera de AWS.

Para los prerrequisitos de herramientas locales (Docker, Python, etc.) y configuración del entorno de desarrollo, consulta el [README principal del repositorio](../../README.md).

### Arquitectura de red en AWS

La parte que más confusión genera a quienes implementan este tipo de solución por primera vez es la red. Managed Service for Apache Flink corre en subnets privadas, y necesita acceder a S3 (para el lakehouse), a Glue (para el catálogo) y a Secrets Manager (para las credenciales de los RDS). Ninguno de esos tres servicios se encuentra dentro de la VPC, por lo que sin la configuración correcta de endpoints, Flink no puede alcanzarlos.

La solución usa dos tipos de endpoints de VPC. Para S3 se usa un VPC Gateway Endpoint, que es gratuito y enruta el tráfico hacia S3 directamente a través de la red de AWS sin salir a internet. Para Glue y Secrets Manager se usan VPC Interface Endpoints (PrivateLink), que crean interfaces de red dentro de los subnets privados y permiten que Flink acceda a esos servicios como si fueran recursos internos de la VPC.

El diagrama a continuación muestra la topología completa: los security groups, los subnets, los ENIs de Flink, y los endpoints de red.

<p align="center">
  <img src="files/cdc_hudson_iceberg.jpg" alt="architecture" width="900" />
</p>

### 1. Preparar RDS MySQL: habilitar binlogs

Para que Flink pueda capturar cambios de MySQL, la instancia RDS debe tener habilitado el binlog con el formato correcto. Esto se configura a través de un **DB Parameter Group** en AWS RDS.

En la consola de AWS, navega a RDS > Parameter groups y crea un nuevo parameter group de tipo `mysql8.4` (o la versión que uses). Dentro del parameter group, configura los siguientes parámetros:

| Parámetro | Valor requerido |
|---|---|
| `binlog_format` | `ROW` |
| `binlog_row_image` | `FULL` |
| `server_id` | `1` o mayor |
| `binlog_expire_logs_seconds` | `86400` (1 día mínimo) |
| `binlog_checksum` | `NONE` |

Una vez creado el parameter group, asocialo a la instancia RDS desde la sección "Modify" de la instancia, en el campo "DB Parameter Group". El cambio no aplica de inmediato: **es necesario reiniciar la instancia RDS** para que los parámetros surtan efecto. Puedes verificar que el reinicio fue exitoso conectándote a la base de datos y ejecutando:

```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
```

Ambos deben devolver `ON` y `ROW` respectivamente.

Una vez verificado el binlog, crea la base de datos, las tablas y el usuario de replicación ejecutando el contenido de [hudson-horner_db_startup.sql](files/hudson-horner_db_startup.sql) con tu usuario maestro de RDS. El archivo contiene el DDL completo de `hudson_orders`, los datos de prueba iniciales, y los comandos para crear el usuario `cdc_user` con los permisos mínimos necesarios para CDC.

> Nota: Para este proyecto los RDS están configurados con subnets públicos y un internet gateway para facilitar la conexión desde herramientas locales como DBeaver. En un entorno productivo se recomienda usar subnets privados, idealmente los mismos que utilizará el job de Flink.

### 2. Preparar RDS PostgreSQL: habilitar replication slots

La configuración en PostgreSQL sigue una lógica similar a MySQL, pero el mecanismo es distinto. En lugar de binlogs, PostgreSQL usa el WAL (Write-Ahead Log) con decodificación lógica.

En la consola de AWS, crea un **DB Cluster Parameter Group** de tipo `postgres14` (o la versión que uses) y configura:

| Parámetro | Valor requerido |
|---|---|
| `rds.logical_replication` | `1` |
| `max_replication_slots` | `5` o mayor |
| `max_wal_senders` | `5` o mayor |
| `wal_sender_timeout` | `0` (deshabilita timeout) |

Asocia el cluster parameter group a la instancia RDS y **reinicia la instancia**. Para verificar que los cambios aplicaron:

```sql
SHOW rds.logical_replication;
SHOW wal_level;
SHOW max_wal_senders;
```

`wal_level` debe devolver `logical`.

Luego ejecuta el contenido de [hudson-horner_db_startup.sql](files/hudson-horner_db_startup.sql) con el usuario maestro, que creará el esquema `hudson_car_production`, la tabla `vehicle_inventory`, los datos de prueba, el usuario `cdc_user` con permisos de replicación, y la publicación `flink_cdc_slot_pub` necesaria para el conector de Flink.

### 3. IAM Role para Flink

Managed Service for Apache Flink necesita un rol IAM con permisos para acceder a S3 (leer el .zip del job y escribir en el lakehouse), Glue (crear y actualizar el catálogo), Secrets Manager (leer las credenciales de los RDS) y CloudWatch (publicar logs y métricas).

El archivo [flink-policy.json](files/flink-policy.json) contiene una política de ejemplo con todos los permisos necesarios. Se recomienda revisarla y ajustar los `Resource` ARNs para restringirla únicamente a los recursos específicos del proyecto antes de usar en producción.

Para crear el rol:

1. En la consola de IAM, crea una nueva política llamada `flink-policy` usando el contenido de `flink-policy.json`.
2. Crea un nuevo rol IAM llamado `flink-role` con tipo de entidad de confianza **AWS Service** y el servicio `kinesisanalytics.amazonaws.com`.
3. Adjunta la política `flink-policy` al rol.

Para ejecutar el job localmente también necesitas un usuario IAM con la misma política adjunta y sus access keys configuradas en el archivo `.env` del proyecto.


### 4. Security Groups

Los cinco security groups que necesitas y su configuración de inbound/outbound son los siguientes:

1. **flink-sg** — Security group que se asignará al job de Managed Flink.
    - Inbound: All traffic desde el CIDR de tu VPC
    - Outbound: All traffic

2. **rds-sg** — Security group para la instancia RDS MySQL.
    - Inbound: All traffic desde tu IP local (para conexión desde DBeaver u otro cliente SQL); MYSQL/Aurora (TCP 3306) desde `flink-sg`
    - Outbound: All traffic

3. **rds-postgres-sg** — Security group para la instancia RDS PostgreSQL.
    - Inbound: All traffic desde tu IP local; PostgreSQL (TCP 5432) desde `flink-sg`
    - Outbound: All traffic

4. **flink-glue-vpce-sg** — Security group para el VPC Interface Endpoint de Glue.
    - Inbound: HTTPS (TCP 443) desde `flink-sg`
    - Outbound: All traffic

5. **flink-secret-manager-vpce-sg** — Security group para el VPC Interface Endpoint de Secrets Manager.
    - Inbound: HTTPS (TCP 443) desde `flink-sg`
    - Outbound: All traffic

### 5. Recursos AWS: buckets, endpoints y secreto

Con los security groups creados, el siguiente paso es provisionar los recursos de red y almacenamiento. Los pasos a continuación deben ejecutarse en el orden indicado:

**S3 Buckets**
- Crea un bucket para el lakehouse de Iceberg (ej. `s3://hudson-lakehouse`). Este bucket es donde Flink escribirá los archivos de ICEBERG.
- Crea un bucket separado para los artifacts del job de Flink (ej. `s3://flink-artifacts`). Aquí subirás el `.zip` compilado.

**VPC Gateway Endpoint para S3**
Crea un VPC Gateway Endpoint asociado al servicio `com.amazonaws.<region>.s3`, vinculado a los subnets privados donde se desplegará Flink.

> Nota: Este endpoint es gratuito y garantiza que el tráfico hacia S3 no salga a internet.

**VPC Interface Endpoints (PrivateLink)**
Crea dos VPC Interface Endpoints:
- Uno para `com.amazonaws.<region>.glue`, asignando `flink-glue-vpce-sg` como security group.
- Uno para `com.amazonaws.<region>.secretsmanager`, asignando `flink-secret-manager-vpce-sg`.

Ambos deben desplegarse en los mismos subnets privados que usará Flink (uno por subnet).

**Secreto en Secrets Manager**
Crea un secreto con el nombre `flink/<env>`, donde `<env>` coincide con el valor de la propiedad `env` que configurarás en los runtime properties del job. Por ejemplo, si `env=stg`, el secreto debe llamarse `flink/stg`.

> Importante: No uses `dev` como valor de `env` en AWS. Esta variable está reservada para ejecución local, donde el job lee directamente del .env para los secretos.

El contenido del secreto debe seguir la estructura de [flink_secret_stg.json](files/flink_secret_stg.json):

```json
{
    "MYSQL_HOSTNAME": "your-rds-mysql-endpoint",
    "MYSQL_PORT": "3306",
    "MYSQL_USERNAME": "cdc_user",
    "MYSQL_PASSWORD": "your_secure_password",
    "MYSQL_DATABASE": "hudson_orders",
    "POSTGRES_HOSTNAME": "your-postgres-rds",
    "POSTGRES_PORT": "5432",
    "POSTGRES_USERNAME": "cdc_user",
    "POSTGRES_PASSWORD": "your_secure_password",
    "POSTGRES_DATABASE": "hudson_manufacturing",
    "POSTGRES_SCHEMA": "hudson_car_production"
}
```

### 6. Ejecutar el job localmente

Antes de desplegar en AWS es recomendable verificar que el job corre correctamente en local. Las instrucciones completas están en el [README principal del repositorio](../../README.md). En resumen, el proceso consiste en copiar el archivo `.env.example` como `.env` y completarlo con las credenciales del usuario IAM creado en el paso 3, luego levantar el entorno con Docker Compose.

Una vez verificado el job en local, compila el artifact listo para AWS con:

```bash
COMPILE_ZIP_SUFFIX=v1.0.0 COMPILE_INCLUDE_TIMESTAMP=true ./scripts/compile-job.sh jobs/cdc_mysql_postgres_iceberg
```

El archivo `.zip` resultante quedará en la carpeta `compiled_jobs/`. Súbelo al bucket S3 de artifacts creado en el paso anterior.


### 7. Crear la aplicación en Managed Service for Apache Flink

En la consola de AWS, navega a Managed Service for Apache Flink y selecciona "Create streaming application - create from scratch". Completa los campos con los siguientes valores:

- **Nombre de la aplicación**: `cdc_mysql_postgres_iceberg`
- **Versión de Apache Flink**: `1.20`
- **Acceso a recursos**: selecciona "Choose from IAM roles that Managed Service for Apache Flink can assume" y elige `flink-role`
- **Plantilla de configuración**: Desarrollo

Haz clic en "Create streaming application".

Una vez creada, haz clic en "Configure" para completar la configuración:

**Ubicación del código**
- Selecciona el bucket S3 donde subiste el `.zip`
- Ruta al objeto: `cdc_mysql_postgres_iceberg.zip`

**Snapshots**: Habilitar

**Supervisión con CloudWatch**: Dejar en nivel de métricas por task

**Conectividad de VPC**: Selecciona "Custom VPC configuration" y elige los dos subnets privados donde desplegaste los Interface Endpoints de Glue y Secrets Manager, junto con `flink-sg` como security group.

#### Runtime Properties

Esta es la sección más importante. Aquí se definen todas las propiedades de configuración del job, equivalentes al `application_properties.json` que se usa en local. Deben ingresarse una a una con su Group ID, Property Key y valor.

<p align="center">
  <img src="files/runtime-properties.png" alt="runtimeproperties" width="450" />
</p>

| Group ID | Property Key | Valor | Descripción |
|---|---|---|---|
| `ApplicationConfig` | `env` | `stg` | Ambiente de ejecución. Debe coincidir con el nombre del secreto en Secrets Manager (`flink/<env>`). No usar `dev`. |
| `ApplicationConfig` | `aws_region` | `us-west-2` | Región AWS donde están los recursos (S3, Glue, Secrets Manager). |
| `ApplicationConfig` | `s3_lakehouse` | `s3://hudson-lakehouse` | URI del bucket S3 que actúa como almacenamiento del lakehouse Iceberg. |
| `ApplicationConfig` | `glue_catalog` | `glue_catalog` | Nombre del catálogo Iceberg respaldado por AWS Glue. |
| `ApplicationConfig` | `glue_database` | `hudson` | Nombre de la base de datos en Glue donde se creará la tabla `request_vehicle_availability`. (si no existe flink la creará por nosotros) |
| `ApplicationConfig` | `scan_startup_mode` | `initial` | Modo de inicio del CDC. `initial` realiza un snapshot completo de las tablas antes de comenzar a capturar cambios incrementales. |
| `ApplicationConfig` | `postgres_slot_name` | `flink_cdc_slot` | Nombre del slot de replicación y publicación en PostgreSQL creado en los pasos previos. |
| `kinesis.analytics.flink.run.options` | `python` | `main.py` | Indica a Managed flink el nombre del script de python que sirve como entry point del job. |
| `kinesis.analytics.flink.run.options` | `jarfile` | `lib/pyflink-dependencies.jar` | Indica a Managed flink la ubicación del JAR con las dependencias Java necesarias para PyFlink. |
| `kinesis.analytics.flink.run.options` | `pyFiles` | `dep/` | Indica a Managed flink el directorio con las dependencias python del job. |

Guarda los cambios y haz clic en "Run without snapshot".


### 8. Monitorear el job en CloudWatch

Una vez ejecutado, el estado de la aplicación pasará a `Starting`. Mientras tanto, abre CloudWatch y navega a los log groups del job para verificar que no haya errores de conexión a las bases de datos o a los endpoints. Cuando el estado cambie a `Running`, abre el enlace "Apache Flink Dashboard" desde la consola del job. En el dashboard de Flink verás el grafo del job con los operadores activos.

<p align="center">
  <img src="files/managed-flink-ui.png" alt="managed-flink-ui" width="800" />
</p>

### 9. Verificar los datos en Athena

Con el job en estado `Running`, navega a AWS Glue y confirma que se creó la base de datos `hudson` y dentro de ella la tabla `request_vehicle_availability` apuntando al path en S3.

Abre Amazon Athena, selecciona el catálogo de Glue y ejecuta:

```sql
SELECT * FROM hudson.request_vehicle_availability;
```

Deberías ver los primeros registros calculados a partir de los datos iniciales cargados en los RDS.

<p align="center">
  <img src="files/request_vehicle_availability_athena_before.png" alt="request_vehicle_availability_before" width="800" />
</p>

---

## Demostración: CDC en acción

<p align="center">
  <img src="files/hudson-mysql-postgres-diagram.png" alt="hhudson-cdc" width="800" />
</p>

Con el job corriendo, el siguiente paso es ver la arquitectura funcionar con una latencia aceptable. Vamos a insertar datos en ambos RDS y observar cómo Flink los captura, los une y actualiza la tabla Iceberg en segundos.

1. Conectate a la instancia RDS MySQL (`hudson_orders`) con tu cliente SQL y ejecuta lo siguiente para añadir un nuevo cliente y sus solicitudes de vehículos:

```sql
INSERT INTO hudson_orders.person (first_name, last_name, email, phone, curp, dob, isActive)
VALUES ('Alvaro', 'Chavez', 'Alvaachav@hudson.com', '555-0006', 'AlCH911214MDFRGL06', '1997-02-14', 1);

INSERT INTO hudson_orders.requests (person_id, vehicle_code, created_at, isActive)
VALUES (13, 'PLT-NJ', NOW(), 1),
       (14, 'PLT-NJ', NOW(), 1),
       (14, 'PLT-NJ', NOW(), 1);
```

2. Conectate ahora a la instancia RDS PostgreSQL (`hudson_manufacturing`) y añade nuevas unidades al inventario de la planta para simular la llegada de vehículos recién fabricados:

```sql
INSERT INTO hudson_car_production.vehicle_inventory
    (vehicle_id, vin, model, trim_level, color, vehicle_code, production_date, inventory_status, msrp, updated_at, is_active)
VALUES
    (1010, '1HGBH41JXMN000015', 'Hudson Metro',  'EV',      'Red', 'PLT-MD', '2026-05-21', 'AVAILABLE',    43000.00, NOW(), TRUE),
    (1011, '1HGBH41JXMN000019', 'Hudson Falcon', 'Sport',   'Red', 'PLT-MD', '2026-06-21', 'AVAILABLE',    32000.00, NOW(), TRUE),
    (1012, '1HGBH41JXMN000016', 'Hudson Sierra', 'Luxury',  'Red', 'PLT-PA', '2026-06-21', 'AVAILABLE',    41000.00, NOW(), TRUE),
    (1013, '1HGBH41JXMN000017', 'Hudson Falcon', 'Sport',   'Red', 'PLT-NJ', '2026-06-21', 'QUALITY_HOLD', 32000.00, NOW(), TRUE);
```

3. Espera unos segundos y vuelve a ejecutar el `SELECT` en Athena. Verás los valores de `active_requests`, `requests_with_availability` y `coverage_pct` actualizados reflejando los cambios que acabas de insertar en ambas bases de datos.

<p align="center">
  <img src="files/request_vehicle_availability_athena_after.png" alt="request_vehicle_availability_after" width="800" />
</p>

### Time Travel con Iceberg

Una de las ventajas de Iceberg es que cada escritura genera un snapshot versionado. Esto permite consultar el estado de la tabla en cualquier punto del pasado usando time travel directamente desde Athena:

```sql
SELECT * FROM hudson.request_vehicle_availability 
FOR TIMESTAMP AS OF TIMESTAMP '2026-06-27 03:05:00 UTC';
```

<p align="center">
  <img src="files/timetravel.png" alt="timetravel" width="800" />
</p>

---

## Limpieza de Recursos

Si seguiste este artículo con fines de aprendizaje o prueba, es importante eliminar los recursos creados para evitar cargos continuos en tu cuenta de AWS. Los servicios que generan costo mientras están activos son principalmente el job de Flink, los RDS y los VPC Interface Endpoints.

Elimina los recursos en el siguiente orden para evitar errores de dependencia:

**1. Detener y eliminar la aplicación de Managed Flink**
En la consola de Managed Service for Apache Flink, selecciona la aplicación `cdc_mysql_postgres_iceberg`, haz clic en "Stop" y espera a que el estado cambie a `Ready`. Luego selecciona "Delete application". Si habilitaste snapshots, el sistema te preguntará si deseas eliminarlos también; confirma la eliminación.

**2. Eliminar las instancias RDS**
En la consola de RDS, selecciona cada instancia (`hudson-db` y `hudson-manufacturing-db`), haz clic en "Delete" y desmarca la opción de crear un snapshot final si no lo necesitas. Los parameter groups asociados pueden eliminarse después de las instancias.

**3. Eliminar los VPC Interface Endpoints**
En la consola de VPC > Endpoints, selecciona los dos Interface Endpoints creados para Glue y Secrets Manager y elimínalos. El Gateway Endpoint de S3 también puede eliminarse; es gratuito pero conviene mantener la cuenta limpia.

**4. Vaciar y eliminar los buckets S3**
S3 no permite eliminar buckets con contenido. Primero vacía cada bucket (selecciona todos los objetos y elimínalos, incluyendo versiones anteriores si tienes versionado habilitado), y luego elimina el bucket. Esto aplica tanto para el bucket del lakehouse como para el de artifacts de Flink.

**5. Eliminar el secreto de Secrets Manager**
En la consola de Secrets Manager, selecciona el secreto `flink/<env>` y elimínalo. Ten en cuenta que por defecto Secrets Manager aplica un período de recuperación de 30 días; si quieres eliminación inmediata, desmarca esa opción al confirmar.

**6. Eliminar los security groups**
Los security groups no generan costo, pero si deseas limpiar completamente elimínalos en orden inverso a su creación: primero los de los endpoints (`flink-glue-vpce-sg`, `flink-secret-manager-vpce-sg`), luego los de los RDS (`rds-sg`, `rds-postgres-sg`) y finalmente `flink-sg`.

**7. Eliminar el rol y la política IAM**
En IAM, desconecta la política `flink-policy` del rol `flink-role`, elimina el rol y luego elimina la política. Si creaste un usuario IAM para ejecución local, elimínalo también junto con sus access keys.

---

## Conclusiones

Lo que se construyó en este artículo no es la única solución disponible para Hudson, pero, es un patrón que resuelve uno de los problemas más comunes y costosos en arquitecturas de datos modernas: cómo mantener datos frescos provenientes de múltiples fuentes heterogéneas, disponibles en tiempo casi real, sin los costos ni la rigidez de un Data Warehouse tradicional.

El patrón CDC + Flink + Iceberg funciona porque cada pieza resuelve un problema específico. CDC elimina la necesidad de hacer polling sobre las bases de datos origen, reduciendo la latencia a segundos y el impacto sobre los sistemas de producción. Flink actúa como el punto de unión: no importa que los datos vengan de MySQL, PostgreSQL, o cualquier otra fuente compatible; Flink los trata como streams y permite expresar transformaciones complejas en SQL estándar. Iceberg cierra el ciclo almacenando el resultado en un formato abierto que cualquier motor puede leer, con transacciones ACID, versionado y evolución de esquema sin reescribir datos.

Para la empresa imaginaria Hudson, esto significó que las agencias pudieron alimentar la métricas de disponibilidad de vehículos en tiempo casi real en lugar de esperar al ETL nocturno. Los data scientists encontraron un dataset único, versionado y sin duplicaciones desde el cual construir sus modelos. Y el equipo de ingeniería pudo presindir de un Datawarehouse para usar un entorno más flexible para todos.

---

## Referencias

- Apache Flink CDC. (s.f.). *Flink CDC sources — Supported Connectors*. Apache Flink CDC Documentation. https://nightlies.apache.org/flink/flink-cdc-docs-master/docs/connectors/flink-sources/overview/

- Apache Iceberg. (s.f.). *Documentation*. Apache Iceberg. https://iceberg.apache.org/docs/latest/

- Apache Software Foundation. (s.f.). *What is Apache Flink? — Applications*. Apache Flink. https://flink.apache.org/what-is-flink/flink-applications/

- Amazon Web Services. (s.f.-a). *¿Qué es un lakehouse de datos?* Amazon Web Services. https://aws.amazon.com/es/what-is/data-lakehouse/

- Amazon Web Services. (s.f.-b). *Amazon Managed Service para Apache Flink*. Amazon Web Services. https://aws.amazon.com/es/managed-service-apache-flink/

- Databricks. (2025). *What is Change Data Capture?* Databricks Blog. https://www.databricks.com/blog/what-is-change-data-capture

---
