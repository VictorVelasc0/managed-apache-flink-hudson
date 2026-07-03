-- ----------------------------------------------------------------------
-- This files contains all the DDL and DML for the Hudson Horner CDC Demo
-- ----------------------------------------------------------------------

------------------------------------------------
-- DDL Mysql hudson_db -------------------------
-- ---------------------------------------------

CREATE DATABASE IF NOT EXISTS hudson_orders;


CREATE TABLE hudson_orders.person (
  person_id INT AUTO_INCREMENT PRIMARY KEY,
  first_name VARCHAR(100) NOT NULL,
  last_name VARCHAR(100) NOT NULL,
  email VARCHAR(200),
  phone VARCHAR(30),
  curp VARCHAR(50),
  dob DATE,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  isActive TINYINT(1) NOT NULL DEFAULT 1
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;


CREATE TABLE hudson_orders.requests (
  request_id INT AUTO_INCREMENT PRIMARY KEY,
  person_id INT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  isActive TINYINT(1) NOT NULL DEFAULT 1,
  vehicle_code VARCHAR(20) NOT NULL,
  CONSTRAINT fk_requests_person
    FOREIGN KEY (person_id) REFERENCES person(person_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO hudson_orders.person (first_name, last_name, email, phone, curp, dob, isActive) VALUES
('Ana', 'Lopez', 'ana.lopez@hudson.com', '555-0001', 'LOPA900101MDFRNN01', '1990-01-01', 1),
('Carlos', 'Mendez', 'carlos.mendez@hudson.com', '555-0002', 'MEMC880215HDFRRL02', '1988-02-15', 1),
('Lucia', 'Garcia', 'lucia.garcia@hudson.com', '555-0003', 'GARL920430MDFRRC03', '1992-04-30', 1),
('Jorge', 'Ramirez', 'jorge.ramirez@hudson.com', '555-0004', 'RARJ850706HDFRRM04', '1985-07-06', 1),
('Sofia', 'Torres', 'sofia.torres@hudson.com', '555-0005', 'TOSF950912MDFRRS05', '1995-09-12', 1)
('Elena', 'Vargas', 'elena.vargas@hudson.com', '555-0006', 'VARE910214MDFRGL06', '1991-02-14', 1);

INSERT INTO hudson_orders.requests (person_id, isActive, vehicle_code) VALUES
(1, 1, 'PLT-NJ'),
(2, 1, 'PLT-NJ'),
(3, 1, 'PLT-PA'),
(1, 1, 'PLT-VA'),
(4, 1, 'PLT-PA'),
(5, 1, 'PLT-NC'),
(2, 1, 'PLT-VA'),
(3, 1, 'PLT-NC'),
(4, 1, 'PLT-MD');


-- -----------------
-- CDC Mysql Enabled
-- -----------------

-- 1. Check Binlog is enabled
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'server_id';
call mysql.rds_set_configuration('binlog retention hours', 24);


-- [mysqld] Neccesary fields, this are updated from Parameter groups as DB parameter group in AWS RDS
-- binlog_format = ROW
-- binlog_row_image = FULL
-- server_id  Set this parameter to a value of 1 or greater.
-- binlog_expire_logs_seconds  set this parameter to a value of 86400 seconds (1 day) or greate
-- binlog_checksum NONE
-- log_slave_updates TRUE Set this parameter to TRUE if you are using a MySQL or MariaDB read-replica as a source.
--NOTE: Once you create this parameters you should associate this to the RDS Mysql instance and reboot it to see the changes.


-- 2. Put at least 24 hours or more for bin log retention 
call mysql.rds_set_configuration('binlog retention hours', 24);


-- 3. Create CDC user
CREATE USER IF NOT EXISTS 'cdc_user' IDENTIFIED BY 'your_secure_password';


-- 4. Give all neccesary permissions
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT 
ON *.* TO 'cdc_user';


-- 5. Apply changes
FLUSH PRIVILEGES;


-- 6. Validate connection with new cdc_user
SHOW BINARY LOGS;
SELECT * FROM hudson_orders.person LIMIT 10;


-- -------------------------------------------------
-- DDL Postgres hudson_manufacturing --------------
-- -------------------------------------------------

CREATE SCHEMA IF NOT EXISTS hudson_car_production;
 

CREATE TABLE IF NOT EXISTS hudson_car_production.vehicle_inventory (
  vehicle_id INT PRIMARY KEY,
  vin VARCHAR(17) UNIQUE NOT NULL,
  model VARCHAR(80) NOT NULL,
  trim_level VARCHAR(40),
  color VARCHAR(40),
  vehicle_code VARCHAR(20) NOT NULL,
  production_date DATE NOT NULL,
  inventory_status VARCHAR(20) NOT NULL
    CHECK (inventory_status IN ('AVAILABLE', 'RESERVED', 'SOLD', 'IN_TRANSIT', 'QUALITY_HOLD')),
  msrp NUMERIC(12,2) NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  is_active BOOLEAN NOT NULL DEFAULT TRUE
);


INSERT INTO hudson_car_production.vehicle_inventory
(vehicle_id, vin, model, trim_level, color, vehicle_code, production_date, inventory_status, msrp, is_active)
VALUES
(1001, '1HGBH41JXMN000001', 'Hudson Falcon', 'Sport',   'Red',    'PLT-NJ', '2026-05-01', 'AVAILABLE',    32000.00, TRUE),
(1002, '1HGBH41JXMN000002', 'Hudson Falcon', 'Sport',    'Black',  'PLT-NJ', '2026-05-03', 'AVAILABLE',    29500.00, TRUE),
(1003, '1HGBH41JXMN000003', 'Hudson Sierra', 'Base',  'White',  'PLT-PA', '2026-05-05', 'RESERVED',     41000.00, TRUE),
(1004, '1HGBH41JXMN000004', 'Hudson Sierra', 'Base',    'Gray',   'PLT-PA', '2026-05-08', 'IN_TRANSIT',   36500.00, TRUE),
(1005, '1HGBH41JXMN000005', 'Hudson Urban',  'Base',    'Blue',   'PLT-VA', '2026-05-10', 'AVAILABLE',    27000.00, TRUE),
(1006, '1HGBH41JXMN000006', 'Hudson Urban',  'Base',    'Silver', 'PLT-VA', '2026-05-12', 'QUALITY_HOLD', 28500.00, TRUE),
(1007, '1HGBH41JXMN000007', 'Hudson Terra',  'Offroad', 'Green',  'PLT-NC', '2026-05-15', 'AVAILABLE',    39000.00, TRUE),
(1008, '1HGBH41JXMN000008', 'Hudson Metro',  'EV',      'White',  'PLT-MD', '2026-05-18', 'SOLD',         43000.00, TRUE);


-- --------------------
-- CDC Postgres Enabled
-- --------------------

-- 1. Create replication user
CREATE USER cdc_user LOGIN PASSWORD 'your_secure_password'; 


-- 2. Grant RDS Postgres with the replication role permissions
GRANT rds_replication TO cdc_user;


-- 3. Grant with minimum permissions for your DB and schema to read
GRANT CONNECT ON DATABASE hudson_manufacturing TO cdc_user;
GRANT USAGE ON SCHEMA hudson_car_production TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA hudson_car_production TO cdc_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA hudson_car_production GRANT SELECT ON TABLES TO cdc_user;
ALTER TABLE hudson_car_production.vehicle_inventory REPLICA IDENTITY FULL; -- For all tables in DB


-- 4. Neccesary fields, this are updated from Parameter groups as Cluster Parameter group in AWS RDS
-- wal_level = logical -> in RDS set rds.logical_replication=1
-- Set max_replication_slots to a value greater than 1.
-- Set max_wal_senders to a value greater than 1.
-- wal_sender_timeout parameter ends replication connections that are inactive longer than the specified number of milliseconds.
--	The default for an on-premises PostgreSQL database is 60000 milliseconds (60 seconds).
-- 	Setting the value to 0 (zero) disables the timeout mechanism
--NOTE: Once you create this parameters you should associate this to the RDS Postgres instance and reboot it to see the changes.


-- 5. Create a replication slot publication for all tables in schema 
CREATE PUBLICATION flink_cdc_slot_pub -- flink_slot is the name that will be use in the postgres_slot_name inside the application_properties.json
FOR TABLES IN SCHEMA hudson_car_production;


-- 6. Validate using cdc_user
SHOW rds.logical_replication;
SHOW wal_level;
SHOW max_wal_senders;
SHOW max_replication_slots;
SELECT * FROM hudson_car_production.vehicle_inventory LIMIT 10;



-- ---------------------------
-- Integration test  ---------
-- ---------------------------



-- MySQL: ADD new customer
INSERT INTO hudson_orders.person (first_name, last_name, email, phone, curp, dob, isActive)
VALUES
('Alvaro', 'Chavez', 'Alvaachav@hudson.com', '555-0006', 'AlCH911214MDFRGL06', '1997-02-14', 1);

-- MySQL: This new customer requests
INSERT INTO hudson_orders.requests
(person_id, vehicle_code, created_at, isActive)
VALUES (13, 'PLT-NJ', NOW(), 1),
(14, 'PLT-NJ', NOW(), 1),
(14, 'PLT-NJ', NOW(), 1);




-- Postgres: ADD new vehicle
INSERT INTO hudson_car_production.vehicle_inventory(vehicle_id, vin, model, trim_level, color, vehicle_code, production_date, inventory_status, msrp, updated_at, is_active)
VALUES (1010, '1HGBH41JXMN000015', 'Hudson Metro',  'EV',      'Red',  'PLT-MD', '2026-05-21', 'AVAILABLE',    43000.00, NOW(), TRUE),
(1011, '1HGBH41JXMN000019', 'Hudson Falcon', 'Sport',   'Red',  'PLT-MD', '2026-06-21', 'AVAILABLE',    32000.00, NOW(), TRUE),
(1012, '1HGBH41JXMN000016', 'Hudson Sierra', 'Luxury',  'Red',  'PLT-PA', '2026-06-21', 'AVAILABLE',    41000.00, NOW(), TRUE),
(1013, '1HGBH41JXMN000017', 'Hudson Falcon', 'Sport',   'Red',  'PLT-NJ', '2026-06-21', 'QUALITY_HOLD', 32000.00, NOW(), TRUE);

