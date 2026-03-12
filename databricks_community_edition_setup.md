# Databricks Free / Community Edition Setup Guide for SQL Hands-on Training

This guide is designed for a **classroom-style SQL training setup** in **Databricks Free Edition / Community-style learning workspace** so students can start practicing from day one.

It covers:
- account setup
- workspace basics
- notebook creation
- SQL execution
- sample database setup
- a starter healthcare schema for later lessons

> **Note:** Databricks now documents the free learning workspace as **Databricks Free Edition**. It is intended for students, educators, hobbyists, and experimentation. Current docs note that Free Edition uses **serverless compute**, supports **one SQL warehouse** limited to **2X-Small**, and has daily fair-usage limits; if usage quota is exceeded, compute can become unavailable for the rest of the day. citeturn527837search2turn527837search1turn527837search18

---

## 1. Training Goal

Set up a lightweight Databricks environment where students can:

1. open a notebook
2. run SQL commands
3. create schemas and tables
4. insert sample data
5. practice joins, filters, aggregates, and reporting queries

This setup is intentionally simple so the class can focus on **SQL concepts**, not infrastructure.

---

## 2. What Students Need Before Starting

Each student should have:

- a Databricks Free Edition account
- a laptop with Chrome / Edge / Safari
- stable internet access
- a basic understanding of rows, columns, and tables

Official Databricks getting-started pages for Free Edition and notebooks are here: sign-up/start with Free Edition, general getting-started tutorials, and notebook basics. citeturn527837search2turn527837search0turn527837search5

---

## 3. Recommended Training Approach

Use the environment in this order:

1. **Create one notebook per student**
2. **Run SQL directly in notebook cells**
3. **Create one schema for training**
4. **Create sample tables**
5. **Run practice queries module by module**

Recommended naming convention:

- Catalog: use the default catalog available in the workspace
- Schema: `sql_training`
- Notebook: `01_sql_setup`

This keeps every student aligned during live sessions.

---

## 4. Important Free Edition Notes

Databricks documents these current Free Edition constraints:

- compute is serverless only
- custom compute configurations and GPUs are not available
- SQL warehouses are limited to one **2X-Small** warehouse
- outbound internet access is restricted to trusted domains
- usage is governed by fair-usage limits

Databricks also documents notebook result/output limits, including table results capped at **10,000 rows or 2 MB**, whichever comes first. citeturn527837search1turn527837search10

For training, this is usually fine because your class data will be small.

---

## 5. Initial Workspace Setup

After signing in:

### Step 1: Open the workspace
From the Databricks home page, go to the main workspace.

### Step 2: Create a notebook
Databricks notebook guidance shows you can create a notebook from the workspace UI by choosing **Create** and then **Notebook**. citeturn527837search11turn527837search5

Use these values:

- **Notebook name:** `01_sql_setup`
- **Default language:** `SQL`

### Step 3: Attach compute if prompted
In Free Edition, the environment uses serverless resources rather than custom clusters. If the UI asks for compute or a SQL warehouse, select the available default/free option supported by the workspace. Databricks documents that Free Edition only exposes serverless resources and one small SQL warehouse. citeturn527837search1

---

## 6. How Students Should Run SQL

In a SQL notebook:

- each cell can contain SQL directly
- run one statement or a group of related statements
- end statements with semicolons when practical

Databricks supports notebooks for SQL, Python, Scala, and R, and notebooks are the easiest path for classroom demos. citeturn527837search3turn527837search5turn527837search7

---

## 7. Recommended Folder Structure for Class

Use a simple structure:

```text
Workspace/
  SQL_Training/
    01_sql_setup
    02_basic_select
    03_filters_and_sorting
    04_joins
    05_aggregates
    06_subqueries
```

This makes your course incremental and easy to review.

---

## 8. Starter SQL Setup Script

Paste the following into the first notebook.

### 8.1 Create and select a schema

```sql
CREATE SCHEMA IF NOT EXISTS sql_training;
USE sql_training;
```

This creates a dedicated schema for the class.

---

## 9. Recommended 5-Table Healthcare Model for Training

For SQL teaching, the following 5-table design is strong and realistic:

1. `departments`
2. `doctors`
3. `patients`
4. `appointments`
5. `billing`

### Why this model works well

It allows students to learn:

- simple selects from master tables
- joins across multiple tables
- date filtering
- appointment status analysis
- billing aggregates
- left joins for missing records
- later expansion into window functions

### Relationship overview

```text
departments (1) ---- (*) doctors
                          |
                          |
patients (1) ---- (*) appointments (*) ---- (1) billing
                          |
                          |
                      doctor_id
```

---

## 10. Table Creation Script

Run the following in the `01_sql_setup` notebook.

### 10.1 departments

```sql
CREATE OR REPLACE TABLE departments (
    department_id INT,
    department_name STRING,
    floor_number INT,
    department_head STRING,
    created_date DATE
)
USING DELTA;
```

### 10.2 doctors

```sql
CREATE OR REPLACE TABLE doctors (
    doctor_id INT,
    doctor_name STRING,
    specialty STRING,
    department_id INT,
    hire_date DATE,
    doctor_status STRING
)
USING DELTA;
```

### 10.3 patients

```sql
CREATE OR REPLACE TABLE patients (
    patient_id INT,
    first_name STRING,
    last_name STRING,
    gender STRING,
    date_of_birth DATE,
    phone_number STRING,
    city STRING,
    registration_date DATE
)
USING DELTA;
```

### 10.4 appointments

```sql
CREATE OR REPLACE TABLE appointments (
    appointment_id INT,
    patient_id INT,
    doctor_id INT,
    appointment_date DATE,
    appointment_time STRING,
    visit_type STRING,
    appointment_status STRING,
    consultation_fee DECIMAL(10,2)
)
USING DELTA;
```

### 10.5 billing

```sql
CREATE OR REPLACE TABLE billing (
    bill_id INT,
    appointment_id INT,
    bill_date DATE,
    total_amount DECIMAL(10,2),
    insurance_amount DECIMAL(10,2),
    patient_pay_amount DECIMAL(10,2),
    payment_status STRING
)
USING DELTA;
```

---

## 11. Sample Data Load Script

### 11.1 departments

```sql
INSERT INTO departments VALUES
(10, 'Cardiology', 2, 'Dr. Meera Shah', '2024-01-01'),
(20, 'Neurology', 3, 'Dr. Kevin Lewis', '2024-01-01'),
(30, 'Orthopedics', 4, 'Dr. Anita Rao', '2024-01-01'),
(40, 'Pediatrics', 1, 'Dr. John Mathew', '2024-01-01'),
(50, 'General Medicine', 2, 'Dr. Sarah Khan', '2024-01-01');
```

### 11.2 doctors

```sql
INSERT INTO doctors VALUES
(101, 'Dr. Arjun Patel', 'Cardiologist', 10, '2021-06-15', 'ACTIVE'),
(102, 'Dr. Emily Chen', 'Neurologist', 20, '2020-03-10', 'ACTIVE'),
(103, 'Dr. Ravi Kumar', 'Orthopedic Surgeon', 30, '2022-08-01', 'ACTIVE'),
(104, 'Dr. Lisa George', 'Pediatrician', 40, '2019-01-20', 'ACTIVE'),
(105, 'Dr. Michael Reed', 'General Physician', 50, '2018-09-30', 'ACTIVE');
```

### 11.3 patients

```sql
INSERT INTO patients VALUES
(1001, 'John', 'Smith', 'M', '1990-05-12', '5551001', 'Los Angeles', '2025-01-05'),
(1002, 'Mary', 'Johnson', 'F', '1992-07-19', '5551002', 'Burbank', '2025-01-10'),
(1003, 'David', 'Brown', 'M', '1988-11-03', '5551003', 'Glendale', '2025-01-11'),
(1004, 'Lisa', 'Wilson', 'F', '1995-02-25', '5551004', 'Pasadena', '2025-01-15'),
(1005, 'James', 'Taylor', 'M', '1991-09-14', '5551005', 'Los Angeles', '2025-01-20'),
(1006, 'Sophia', 'Anderson', 'F', '1993-04-17', '5551006', 'Burbank', '2025-01-22');
```

### 11.4 appointments

```sql
INSERT INTO appointments VALUES
(5001, 1001, 101, '2025-02-01', '09:00', 'CONSULTATION', 'COMPLETED', 200.00),
(5002, 1002, 102, '2025-02-01', '10:30', 'CONSULTATION', 'COMPLETED', 250.00),
(5003, 1003, 103, '2025-02-02', '11:00', 'FOLLOW_UP', 'SCHEDULED', 180.00),
(5004, 1004, 104, '2025-02-02', '14:00', 'CONSULTATION', 'CANCELLED', 150.00),
(5005, 1005, 105, '2025-02-03', '15:30', 'CONSULTATION', 'COMPLETED', 120.00),
(5006, 1001, 105, '2025-02-05', '16:00', 'FOLLOW_UP', 'COMPLETED', 100.00),
(5007, 1006, 104, '2025-02-06', '13:00', 'CONSULTATION', 'NO_SHOW', 150.00);
```

### 11.5 billing

```sql
INSERT INTO billing VALUES
(9001, 5001, '2025-02-01', 200.00, 120.00, 80.00, 'PAID'),
(9002, 5002, '2025-02-01', 250.00, 150.00, 100.00, 'PAID'),
(9003, 5005, '2025-02-03', 120.00, 0.00, 120.00, 'PENDING'),
(9004, 5006, '2025-02-05', 100.00, 20.00, 80.00, 'PARTIAL');
```

---

## 12. Validation Queries

After loading the data, run:

```sql
SELECT * FROM departments;
SELECT * FROM doctors;
SELECT * FROM patients;
SELECT * FROM appointments;
SELECT * FROM billing;
```

Then validate counts:

```sql
SELECT 'departments' AS table_name, COUNT(*) AS row_count FROM departments
UNION ALL
SELECT 'doctors', COUNT(*) FROM doctors
UNION ALL
SELECT 'patients', COUNT(*) FROM patients
UNION ALL
SELECT 'appointments', COUNT(*) FROM appointments
UNION ALL
SELECT 'billing', COUNT(*) FROM billing;
```

Expected result:

- departments = 5
- doctors = 5
- patients = 6
- appointments = 7
- billing = 4

---

## 13. First Hands-on Queries for Students

### Basic level

```sql
SELECT * FROM patients;
```

```sql
SELECT first_name, last_name, city
FROM patients;
```

```sql
SELECT *
FROM appointments
WHERE appointment_status = 'COMPLETED';
```

```sql
SELECT *
FROM doctors
ORDER BY doctor_name;
```

### Intermediate starter level

```sql
SELECT p.patient_id,
       p.first_name,
       p.last_name,
       a.appointment_date,
       a.appointment_status
FROM patients p
JOIN appointments a
  ON p.patient_id = a.patient_id;
```

```sql
SELECT d.doctor_name,
       COUNT(*) AS total_appointments
FROM doctors d
JOIN appointments a
  ON d.doctor_id = a.doctor_id
GROUP BY d.doctor_name;
```

```sql
SELECT p.first_name,
       p.last_name,
       SUM(b.patient_pay_amount) AS total_patient_payment
FROM patients p
JOIN appointments a
  ON p.patient_id = a.patient_id
JOIN billing b
  ON a.appointment_id = b.appointment_id
GROUP BY p.first_name, p.last_name;
```

---

## 14. Practice Exercises for the Next Session

Ask students to solve these:

1. Show all patients from Los Angeles.
2. Show all doctors in department 40.
3. Count appointments by status.
4. Find total consultation fee by doctor.
5. Show patients who have more than one appointment.
6. Show appointments that do not yet have a billing record.
7. Find total billed amount by payment status.
8. Show doctor name with department name.
9. Find the patient with the highest total payment.
10. List cancelled and no-show appointments only.

---

## 15. Classroom Best Practices

For smooth sessions:

- keep each class to one notebook topic
- ask students to run DDL first, then DML, then queries
- keep row counts small at the beginning
- explain joins visually before writing SQL
- make students predict output before execution
- save one clean “master notebook” for yourself

---

## 16. Common Issues Students May Face

### Issue: notebook not running
Possible cause: compute / SQL warehouse not ready.

### Issue: schema not found
Possible cause: `USE sql_training;` not executed.

### Issue: table already exists or duplicate data
Use `CREATE OR REPLACE TABLE` and rerun inserts only when intended.

### Issue: no billing rows for some appointments
That is intentional for left join practice.

### Issue: output truncated
Databricks documents notebook/table output limits in Free Edition environments. citeturn527837search10

---

## 17. What to Build Next

After this setup, the course can proceed in this order:

1. basic `SELECT`
2. filtering with `WHERE`
3. sorting and aliases
4. joins
5. aggregate functions
6. `GROUP BY` and `HAVING`
7. subqueries
8. CTEs
9. window functions

---

## 18. Suggested Trainer Deliverables

Keep these ready:

- one clean setup notebook
- one student exercise notebook
- one answer key notebook
- one markdown handout with schema diagram and practice questions

---

## 19. References

- Databricks Free Edition overview and sign-up. citeturn527837search2
- Databricks getting-started tutorials. citeturn527837search0
- Query and visualize data from a notebook. citeturn527837search3
- Databricks notebooks documentation. citeturn527837search5turn527837search7
- Free Edition limitations. citeturn527837search1
- Notebook limitations. citeturn527837search10

