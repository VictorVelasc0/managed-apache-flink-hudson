# Turning RDS into a Data Lakehouse: CDC + Managed Flink + Iceberg on AWS

▶️ [Watch the demo](https://www.youtube.com/watch?v=9omLgUNXoyk&t=5s)

[Leer este artículo en Español](README.es.md)

If you've ever worked on a data team, you've probably heard a conversation like this: "We need data 'X' from source 'A', joined with data 'Y' from source 'B' to produce dataset or table 'Z'". It sounds simple, but the problem starts when those datasets live in two completely different databases and that number keeps growing with different schemas, updating at different rates, while your users want that information almost instantly. That's when things get complicated.

This is the story of Hudson Hornet, a **fake** company that both manufactures vehicles and sells them through dealerships across different states. While the name is fake, the problem they faced is completely real, and we'll see it repeat itself across dozens of industries: e-commerce, fintech, logistics, manufacturing.

<p align="center">
  <img src="files/hudson-hornet.png" alt="hudson-hornet" width="700" />
</p>

## Context and Problem

A few years ago, Hudson's data team was small: their mission was essentially to extract data from `hudson_orders` (MySQL) and `hudson_manufacturing` (PostgreSQL) and load it into a traditional Data Warehouse. A classic batch ETL, once a day.

As the company grew, what used to take 30 minutes now took hours. Data Warehouse costs became unsustainable. And when data scientists arrived expecting clean datasets, what they found was chaos: the data was there, but not in the format or structure they needed. They started building their own extracts, and soon the data lake was flooded with different versions of the same data, with no clear record of which was authoritative or how it had been built.

At the same time, dealerships needed to respond to customers in near real-time: "Do we have units available for delivery within the next 5 days?" But data arrived once a day. A dealership could promise a vehicle that had already been reserved 6 hours earlier without that morning's ETL reflecting it. The data team was pushed to run the ETL every 4 hours, then more frequently. Jobs overlapped, generated locks, costs kept rising, latency remained unacceptable, and the traditional batch ETL + Data Warehouse system had hit its limit.

## What This Article (and This Job) Are About

This article describes an implementation to solve the problems of the fake company Hudson using a modern event-driven architecture. Instead of batch ETLs, we'll use Change Data Capture (CDC) to capture changes as they occur in the source databases. Apache Flink will act as a unified engine that reads changes from both sources (MySQL and PostgreSQL) in parallel, joins them, transforms them, and writes the results to Apache Iceberg, an open table format that lives in low-cost S3.

The result is a system that:

- Processes data with seconds of latency, not hours
- Costs a fraction of maintaining a traditional Data Warehouse
- Lets data scientists access a unified, versioned (time-traveling), deduplicated dataset with whatever SQL engine they prefer
- Is completely transparent to end users (they run standard SQL, just like a data warehouse via Athena)
- Can scale to millions of changes per second and millions of GBs stored without significantly increasing operational costs

For Hudson Hornet specifically, it will give dealerships access to a metric called `request_vehicle_availability` that tells them, in near real-time, how many active requests for each vehicle model have available inventory in an open table format that is transparent to all teams. It enables sales teams to sell without committing vehicles not yet manufactured, allows manufacturing to better plan production, and gives data scientists fresh, reliable data to build models on (and data analysts the same data to power dashboards).

## Key Concepts

Before diving into the code and configuration, it's worth pausing on the concepts that make this solution possible. You don't need to be an expert in each of them to follow this article, but understanding what each piece does and why it's there helps you grasp the trade-offs of this implementation.

<p align="center">
  <img src="files/cdc-flow.png" alt="flink-cdc" width="700" />
</p>

### Change Data Capture

Imagine that instead of photographing an entire room every few hours to see what changed, you simply had a camera recording in real time every time someone moves something. That, in essence, is Change Data Capture.

CDC is a technique that, rather than periodically extracting full tables, identifies and captures only the changes that occurred in the database since the last read: inserts, updates, and deletes. It does this by reading directly from the database's internal transaction logs the `binlog` in MySQL and the WAL (Write-Ahead Log) in PostgreSQL without running additional queries against the production tables. The result is an incremental, real-time change capture with minimal impact on the source system (Databricks, 2025).

What makes CDC especially valuable in this context is not just speed. It's that it allows connecting multiple sources simultaneously, each with its own capture mechanism, and processing them as a unified event stream. Apache Flink CDC supports native connectors for MySQL, PostgreSQL, MongoDB, Oracle, SQL Server, and many more, all with exactly-once processing guarantees (Apache Flink CDC, n.d.).

### Streaming Architecture

For years, the dominant paradigm for moving data between systems was batch: extract a large volume of records, transform them, and load them to a destination all in a process that runs on a fixed schedule. It's predictable, but it introduces latency by design. Data that arrived during the day isn't available until the nightly process finishes.

Streaming architecture inverts this logic. Data is processed as it arrives, event by event, without waiting for a batch to accumulate. This reduces latency from hours to seconds or milliseconds, and also eliminates the need for maintenance windows or disruptive synchronizations. For use cases like the one built here, where the value of information depends on its freshness, streaming is not an improvement it's a requirement.

### Data Lakehouse

The Data Lakehouse emerged as a response to a classic tension in data architectures. Traditional Data Warehouses offer structure, SQL, governance, and transactional support, but are costly to scale, rigid in the face of schema changes, and unfriendly to machine learning workloads. Data Lakes, on the other hand, offer cheap and flexible storage on S3 or similar, but lack structure, ACID transactions, and version control making them easily turn into data swamps that are hard to govern.

A Data Lakehouse combines the best of both worlds: low-cost object storage with warehouse-grade data management capabilities, such as ACID transactions, schema enforcement, versioning, and standard SQL access. According to AWS, a lakehouse allows storing raw data in a variety of formats from multiple sources, and consuming it for both business intelligence analytics and machine learning model training, from a single copy of the data (Amazon Web Services, n.d.).

### Apache Iceberg

Apache Iceberg is an open table format designed to work with large volumes of analytical data stored in distributed file systems like S3. Unlike simply saving Parquet files in a bucket, Iceberg adds a metadata layer that turns those files into a table with all the capabilities one would expect from a modern system: schema evolution without rewriting data, read/write isolation, snapshots for time travel, and support for multiple concurrent writers (Apache Iceberg, n.d.).

What makes it relevant for this particular architecture is its universal compatibility. An Iceberg table can be read by Flink, Spark, Athena, Trino, DuckDB, Snowflake, and dozens of other engines without any conversion or duplication. That means the same dataset Flink writes in real time can be queried by an analyst in Athena, used by an ML model in SageMaker, or visualized in a QuickSight dashboard all seeing exactly the same up-to-date data.

### Apache Flink

Apache Flink is a stream processing framework designed for stateful computations over continuous data flows. Unlike micro-batch-oriented solutions, Flink processes each event individually and maintains distributed state across its operators, allowing it to execute complex operations such as joins across multiple streams, time-windowed aggregations, and pattern detection all with exactly-once consistency guarantees even in the face of failures (Apache Software Foundation, n.d.).

For this project, Flink acts as the central processing engine that simultaneously reads MySQL binlogs and the PostgreSQL WAL through its CDC connectors, executes the transformation SQL that joins both sources, and writes the results to the Iceberg table. What matters to the user is that all of this is expressed in standard SQL. Flink handles the complexity of coordinating two heterogeneous streams; whoever writes the query only thinks about the result they need.

### Amazon Managed Service for Apache Flink

Amazon Managed Service for Apache Flink is the fully managed AWS service that allows deploying and operating Apache Flink applications without managing servers, clusters, or processing infrastructure. The service handles automatic scaling, high availability with Multi-AZ deployments, checkpoints for failure recovery, and native integration with AWS services like S3, Glue, Secrets Manager, and CloudWatch (Amazon Web Services, n.d.).

In practical terms, this means the job we'll build here can be deployed on AWS with the same configuration it runs locally, without needing to provision or operate any Flink cluster. You only pay for the resources the job consumes while it's running.

---

## Implementation

The high-level data flow is: the two RDS instances act as CDC sources, Flink reads changes from both, transforms them, and writes the results to an Iceberg table stored in S3. The Glue Catalog acts as the metastore so Athena and other engines can discover and query that table.

<p align="center">
  <img src="files/flink-cdc-iceberg.png" alt="stream-to-lakehouse" width="900" />
</p>


### Prerequisites

To follow this article you need the following AWS resources. The steps below assume the `us-west-2` region.

- **RDS MySQL with public endpoint**: The public endpoint makes it easy to run the initial DDL and insert commands from a local client like DBeaver. If queries are run from within the same VPC, the instance can be private without issue.
- **RDS PostgreSQL with public endpoint**: Same consideration as MySQL.
- **Amazon Athena already configured**: With permissions to read from the Glue catalog and a results bucket configured.
- **Internet Gateway in the VPC** *(only if queries will be run from your local machine)*: Required to reach the RDS public endpoints from outside AWS.

For local tooling prerequisites (Docker, Python, etc.) and development environment setup, see the [repository's main README](../../README.md).

### Network Architecture in AWS

The part that causes the most confusion for those implementing this type of solution for the first time is the network. Managed Service for Apache Flink runs in private subnets and needs to access S3 (for the lakehouse), Glue (for the catalog), and Secrets Manager (for the RDS credentials). None of those three services live inside the VPC, so without the correct endpoint configuration, Flink cannot reach them.

The solution uses two types of VPC endpoints. For S3, a VPC Gateway Endpoint is used it's free and routes traffic to S3 directly through the AWS network without going out to the internet. For Glue and Secrets Manager, VPC Interface Endpoints (PrivateLink) are used, which create network interfaces inside the private subnets and allow Flink to access those services as if they were internal VPC resources.

The diagram below shows the complete topology: security groups, subnets, Flink ENIs, and network endpoints.

<p align="center">
  <img src="files/cdc_hudson_iceberg.jpg" alt="architecture" width="900" />
</p>

### 1. Prepare RDS MySQL: Enable Binlogs

For Flink to capture changes from MySQL, the RDS instance must have binlog enabled with the correct format. This is configured through a **DB Parameter Group** in AWS RDS.

In the AWS console, navigate to RDS > Parameter groups and create a new parameter group of type `mysql8.4` (or whichever version you're using). Inside the parameter group, configure the following parameters:

| Parameter | Required value |
|---|---|
| `binlog_format` | `ROW` |
| `binlog_row_image` | `FULL` |
| `server_id` | `1` or higher |
| `binlog_expire_logs_seconds` | `86400` (1 day minimum) |
| `binlog_checksum` | `NONE` |

Once the parameter group is created, associate it with the RDS instance from the instance's "Modify" section, under "DB Parameter Group". The change does not apply immediately: **you must restart the RDS instance** for the parameters to take effect. You can verify the restart was successful by connecting to the database and running:

```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
```

Both must return `ON` and `ROW` respectively.

Once the binlog is verified, create the database, tables, and replication user by running the contents of [hudson-horner_db_startup.sql](files/hudson-horner_db_startup.sql) with your RDS master user. The file contains the complete DDL for `hudson_orders`, the initial test data, and the commands to create the `cdc_user` with the minimum permissions needed for CDC.

> Note: For this project the RDS instances are configured with public subnets and an internet gateway to facilitate connections from local tools like DBeaver. In a production environment it is recommended to use private subnets, ideally the same ones that the Flink job will use.

### 2. Prepare RDS PostgreSQL: Enable Replication Slots

The PostgreSQL configuration follows a similar logic to MySQL, but the mechanism is different. Instead of binlogs, PostgreSQL uses the WAL (Write-Ahead Log) with logical decoding.

In the AWS console, create a **DB Cluster Parameter Group** of type `postgres14` (or your version) and configure:

| Parameter | Required value |
|---|---|
| `rds.logical_replication` | `1` |
| `max_replication_slots` | `5` or higher |
| `max_wal_senders` | `5` or higher |
| `wal_sender_timeout` | `0` (disables timeout) |

Associate the cluster parameter group with the RDS instance and **restart the instance**. To verify the changes applied:

```sql
SHOW rds.logical_replication;
SHOW wal_level;
SHOW max_wal_senders;
```

`wal_level` must return `logical`.

Then run the contents of [hudson-horner_db_startup.sql](files/hudson-horner_db_startup.sql) with the master user, which will create the `hudson_car_production` schema, the `vehicle_inventory` table, test data, the `cdc_user` with replication permissions, and the `flink_cdc_slot_pub` publication required by the Flink connector.

### 3. IAM Role for Flink

Managed Service for Apache Flink needs an IAM role with permissions to access S3 (to read the job `.zip` and write to the lakehouse), Glue (to create and update the catalog), Secrets Manager (to read RDS credentials), and CloudWatch (to publish logs and metrics).

The [flink-policy.json](files/flink-policy.json) file contains a sample policy with all the required permissions. It is recommended to review and adjust the `Resource` ARNs to restrict it to only the specific project resources before using in production.

To create the role:

1. In the IAM console, create a new policy named `flink-policy` using the contents of `flink-policy.json`.
2. Create a new IAM role named `flink-role` with trusted entity type **AWS Service** and the `kinesisanalytics.amazonaws.com` service.
3. Attach the `flink-policy` policy to the role.

To run the job locally, you'll also need an IAM user with the same policy attached and its access keys configured in the project's `.env` file.


### 4. Security Groups

The five security groups you need and their inbound/outbound configuration are as follows:

1. **flink-sg** Security group to be assigned to the Managed Flink job.
    - Inbound: All traffic from your VPC CIDR
    - Outbound: All traffic

2. **rds-sg** Security group for the RDS MySQL instance.
    - Inbound: All traffic from your local IP (for connections from DBeaver or another SQL client); MYSQL/Aurora (TCP 3306) from `flink-sg`
    - Outbound: All traffic

3. **rds-postgres-sg** Security group for the RDS PostgreSQL instance.
    - Inbound: All traffic from your local IP; PostgreSQL (TCP 5432) from `flink-sg`
    - Outbound: All traffic

4. **flink-glue-vpce-sg** Security group for the Glue VPC Interface Endpoint.
    - Inbound: HTTPS (TCP 443) from `flink-sg`
    - Outbound: All traffic

5. **flink-secret-manager-vpce-sg** Security group for the Secrets Manager VPC Interface Endpoint.
    - Inbound: HTTPS (TCP 443) from `flink-sg`
    - Outbound: All traffic

### 5. AWS Resources: Buckets, Endpoints, and Secret

With the security groups created, the next step is to provision the network and storage resources. The steps below must be executed in the order listed:

**S3 Buckets**
- Create a bucket for the Iceberg lakehouse (e.g. `s3://hudson-lakehouse`). This is where Flink will write the Iceberg files.
- Create a separate bucket for the Flink job artifacts (e.g. `s3://flink-artifacts`). This is where you'll upload the compiled `.zip`.

**VPC Gateway Endpoint for S3**
Create a VPC Gateway Endpoint associated with the `com.amazonaws.<region>.s3` service, linked to the private subnets where Flink will be deployed.

> Note: This endpoint is free and guarantees that traffic to S3 does not leave the AWS network.

**VPC Interface Endpoints (PrivateLink)**
Create two VPC Interface Endpoints:
- One for `com.amazonaws.<region>.glue`, assigning `flink-glue-vpce-sg` as the security group.
- One for `com.amazonaws.<region>.secretsmanager`, assigning `flink-secret-manager-vpce-sg`.

Both must be deployed in the same private subnets Flink will use (one per subnet).

**Secret in Secrets Manager**
Create a secret named `flink/<env>`, where `<env>` matches the value of the `env` property you'll configure in the job's runtime properties. For example, if `env=stg`, the secret must be named `flink/stg`.

> Important: Do not use `dev` as the `env` value in AWS. This value is reserved for local execution, where the job reads directly from `.env` for secrets.

The secret contents must follow the structure of [flink_secret_stg.json](files/flink_secret_stg.json):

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

### 6. Run the Job Locally

Before deploying to AWS it is recommended to verify the job runs correctly locally. Full instructions are in the [repository's main README](../../README.md). In summary, the process consists of copying the `.env.example` file as `.env` and filling it with the IAM user credentials created in step 3, then starting the environment with Docker Compose.

Once the job is verified locally, compile the artifact ready for AWS with:

```bash
COMPILE_ZIP_SUFFIX=v1.0.0 COMPILE_INCLUDE_TIMESTAMP=true ./scripts/compile-job.sh jobs/cdc_mysql_postgres_iceberg
```

The resulting `.zip` file will be in the `compiled_jobs/` folder. Upload it to the S3 artifacts bucket created in the previous step.


### 7. Create the Application in Managed Service for Apache Flink

In the AWS console, navigate to Managed Service for Apache Flink and select "Create streaming application - create from scratch". Fill in the fields with the following values:

- **Application name**: `cdc_mysql_postgres_iceberg`
- **Apache Flink version**: `1.20`
- **Access to application resources**: select "Choose from IAM roles that Managed Service for Apache Flink can assume" and choose `flink-role`
- **Configuration template**: Development

Click "Create streaming application".

Once created, click "Configure" to complete the configuration:

**Code location**
- Select the S3 bucket where you uploaded the `.zip`
- Path to object: `cdc_mysql_postgres_iceberg.zip`

**Snapshots**: Enable

**CloudWatch monitoring**: Leave at task-level metrics

**VPC connectivity**: Select "Custom VPC configuration" and choose the two private subnets where you deployed the Glue and Secrets Manager Interface Endpoints, along with `flink-sg` as the security group.

#### Runtime Properties

This is the most important section. This is where all the job configuration properties are defined, equivalent to the `application_properties.json` used locally. They must be entered one by one with their Group ID, Property Key, and value.

<p align="center">
  <img src="files/runtime-properties.png" alt="runtimeproperties" width="450" />
</p>

| Group ID | Property Key | Value | Description |
|---|---|---|---|
| `ApplicationConfig` | `env` | `stg` | Execution environment. Must match the secret name in Secrets Manager (`flink/<env>`). Do not use `dev`. |
| `ApplicationConfig` | `aws_region` | `us-west-2` | AWS region where the resources live (S3, Glue, Secrets Manager). |
| `ApplicationConfig` | `s3_lakehouse` | `s3://hudson-lakehouse` | S3 bucket URI acting as the Iceberg lakehouse storage. |
| `ApplicationConfig` | `glue_catalog` | `glue_catalog` | Name of the Iceberg catalog backed by AWS Glue. |
| `ApplicationConfig` | `glue_database` | `hudson` | Name of the Glue database where the `request_vehicle_availability` table will be created (Flink will create it if it doesn't exist). |
| `ApplicationConfig` | `scan_startup_mode` | `initial` | CDC startup mode. `initial` performs a full snapshot of the tables before beginning to capture incremental changes. |
| `ApplicationConfig` | `postgres_slot_name` | `flink_cdc_slot` | Name of the replication slot and publication in PostgreSQL created in the previous steps. |
| `kinesis.analytics.flink.run.options` | `python` | `main.py` | Tells Managed Flink the name of the Python script that serves as the job entry point. |
| `kinesis.analytics.flink.run.options` | `jarfile` | `lib/pyflink-dependencies.jar` | Tells Managed Flink the location of the JAR with the Java dependencies needed by PyFlink. |
| `kinesis.analytics.flink.run.options` | `pyFiles` | `dep/` | Tells Managed Flink the directory containing the Python dependencies for the job. |

Save the changes and click "Run without snapshot".


### 8. Monitor the Job in CloudWatch

Once started, the application status will move to `Starting`. In the meantime, open CloudWatch and navigate to the job's log groups to verify there are no connection errors to the databases or endpoints. When the status changes to `Running`, open the "Apache Flink Dashboard" link from the job console. In the Flink dashboard you'll see the streamming graph with the active operators.

<p align="center">
  <img src="files/managed-flink-ui.png" alt="managed-flink-ui" width="800" />
</p>

### 9. Verify the Data in Athena

With the job in `Running` state, navigate to AWS Glue and confirm that the `hudson` database was created and inside it the `request_vehicle_availability` table pointing to the S3 path.

Open Amazon Athena, select the Glue catalog, and run:

```sql
SELECT * FROM hudson.request_vehicle_availability;
```

You should see the first records calculated from the initial data loaded into the RDS instances.

<p align="center">
  <img src="files/request_vehicle_availability_athena_before.png" alt="request_vehicle_availability_before" width="800" />
</p>

---

## Demo: CDC in Action

<p align="center">
  <img src="files/hudson-mysql-postgres-diagram.png" alt="hhudson-cdc" width="800" />
</p>

With the job running, the next step is to see the architecture work with acceptable latency. We'll insert data into both RDS instances and observe how Flink captures them, joins them, and updates the Iceberg table in seconds.

1. Connect to the RDS MySQL instance (`hudson_orders`) with your SQL client and run the following to add a new customer and their vehicle requests:

```sql
INSERT INTO hudson_orders.person (first_name, last_name, email, phone, curp, dob, isActive)
VALUES ('Alvaro', 'Chavez', 'Alvaachav@hudson.com', '555-0006', 'AlCH911214MDFRGL06', '1997-02-14', 1);

INSERT INTO hudson_orders.requests (person_id, vehicle_code, created_at, isActive)
VALUES (13, 'PLT-NJ', NOW(), 1),
       (14, 'PLT-NJ', NOW(), 1),
       (14, 'PLT-NJ', NOW(), 1);
```

2. Now connect to the RDS PostgreSQL instance (`hudson_manufacturing`) and add new units to the plant inventory to simulate freshly manufactured vehicles arriving:

```sql
INSERT INTO hudson_car_production.vehicle_inventory
    (vehicle_id, vin, model, trim_level, color, vehicle_code, production_date, inventory_status, msrp, updated_at, is_active)
VALUES
    (1010, '1HGBH41JXMN000015', 'Hudson Metro',  'EV',      'Red', 'PLT-MD', '2026-05-21', 'AVAILABLE',    43000.00, NOW(), TRUE),
    (1011, '1HGBH41JXMN000019', 'Hudson Falcon', 'Sport',   'Red', 'PLT-MD', '2026-06-21', 'AVAILABLE',    32000.00, NOW(), TRUE),
    (1012, '1HGBH41JXMN000016', 'Hudson Sierra', 'Luxury',  'Red', 'PLT-PA', '2026-06-21', 'AVAILABLE',    41000.00, NOW(), TRUE),
    (1013, '1HGBH41JXMN000017', 'Hudson Falcon', 'Sport',   'Red', 'PLT-NJ', '2026-06-21', 'QUALITY_HOLD', 32000.00, NOW(), TRUE);
```

3. Wait a few seconds and run the `SELECT` in Athena again. You'll see the `active_requests`, `requests_with_availability`, and `coverage_pct` values updated reflecting the changes you just inserted into both databases.

<p align="center">
  <img src="files/request_vehicle_availability_athena_after.png" alt="request_vehicle_availability_after" width="800" />
</p>

### Time Travel with Iceberg

One of the advantages of Iceberg is that every write generates a versioned snapshot. This allows querying the state of the table at any point in the past using time travel directly from Athena:

```sql
SELECT * FROM hudson.request_vehicle_availability 
FOR TIMESTAMP AS OF TIMESTAMP '2026-06-27 03:05:00 UTC';
```

<p align="center">
  <img src="files/timetravel.png" alt="timetravel" width="800" />
</p>

---

## Resource Cleanup

If you followed this article for learning or testing purposes, it's important to delete the created resources to avoid ongoing charges in your AWS account. The services that incur costs while active are primarily the Flink job, the RDS instances, and the VPC Interface Endpoints.

Delete the resources in the following order to avoid dependency errors:

**1. Stop and delete the Managed Flink application**
In the Managed Service for Apache Flink console, select the `cdc_mysql_postgres_iceberg` application, click "Stop" and wait for the status to change to `Ready`. Then select "Delete application". If you enabled snapshots, the system will ask whether to delete them as well confirm the deletion.

**2. Delete the RDS instances**
In the RDS console, select each instance (`hudson-db` and `hudson-manufacturing-db`), click "Delete" and uncheck the option to create a final snapshot if you don't need it. The associated parameter groups can be deleted after the instances.

**3. Delete the VPC Interface Endpoints**
In the VPC > Endpoints console, select the two Interface Endpoints created for Glue and Secrets Manager and delete them. The S3 Gateway Endpoint can also be deleted it's free but it's good practice to keep the account clean.

**4. Empty and delete the S3 buckets**
S3 does not allow deleting buckets with content. First empty each bucket (select all objects and delete them, including previous versions if you have versioning enabled), then delete the bucket. This applies to both the lakehouse bucket and the Flink artifacts bucket.

**5. Delete the Secrets Manager secret**
In the Secrets Manager console, select the `flink/<env>` secret and delete it. Note that by default Secrets Manager applies a 30-day recovery window; if you want immediate deletion, uncheck that option when confirming.

**6. Delete the security groups**
Security groups don't incur costs, but if you want a complete cleanup, delete them in reverse order of creation: first the endpoint ones (`flink-glue-vpce-sg`, `flink-secret-manager-vpce-sg`), then the RDS ones (`rds-sg`, `rds-postgres-sg`), and finally `flink-sg`.

**7. Delete the IAM role and policy**
In IAM, detach the `flink-policy` from the `flink-role`, delete the role, then delete the policy. If you created an IAM user for local execution, delete it as well along with its access keys.

---

## Conclusions

What was built in this article is not the only solution available for Hudson, but it is a pattern that solves one of the most common and costly problems in modern data architectures: how to keep fresh data from multiple heterogeneous sources available in near real-time, without the costs or rigidity of a traditional Data Warehouse.

The CDC + Flink + Iceberg pattern works because each piece solves a specific problem. CDC eliminates the need to poll source databases, reducing latency to seconds and the impact on production systems. Flink acts as the joining point: it doesn't matter whether data comes from MySQL, PostgreSQL, or any other compatible source Flink treats them as streams and allows expressing complex transformations in standard SQL. Iceberg closes the loop by storing the result in an open format that any engine can read, with ACID transactions, versioning, and schema evolution without rewriting data.

For the fake company Hudson, this meant dealerships could feed vehicle availability metrics in near real-time instead of waiting for the nightly ETL. Data scientists found a single, versioned, deduplicated dataset to build their models on. And the engineering team was able to move away from a Data Warehouse in favor of a more flexible environment for everyone.

---

## References

- Apache Flink CDC. (n.d.). *Flink CDC sources Supported Connectors*. Apache Flink CDC Documentation. https://nightlies.apache.org/flink/flink-cdc-docs-master/docs/connectors/flink-sources/overview/

- Apache Iceberg. (n.d.). *Documentation*. Apache Iceberg. https://iceberg.apache.org/docs/latest/

- Apache Software Foundation. (n.d.). *What is Apache Flink? Applications*. Apache Flink. https://flink.apache.org/what-is-flink/flink-applications/

- Amazon Web Services. (n.d.-a). *What is a data lakehouse?* Amazon Web Services. https://aws.amazon.com/what-is/data-lakehouse/

- Amazon Web Services. (n.d.-b). *Amazon Managed Service for Apache Flink*. Amazon Web Services. https://aws.amazon.com/managed-service-apache-flink/

- Databricks. (2025). *What is Change Data Capture?* Databricks Blog. https://www.databricks.com/blog/what-is-change-data-capture

---

