# Dynamic Data Ingestion and Storage in HDFS with Automated Hive Integration

## 📌 Project Overview
This project demonstrates an end-to-end data ingestion pipeline where external data is fetched from a public source, stored in **HDFS**, and queried using **Apache Hive**. The solution focuses on validating data accessibility, handling structured datasets, defining schemas, and integrating Hive for data visualization and analysis.  
The workflow can be optionally automated using shell scripting for recurring data ingestion.

---

## 🛠️ Technologies Used
- **Python**
- **API / Public Data Source**
- **HDFS (Hadoop Distributed File System)**
- **Apache Hive**
- **Shell Scripting**
- **Linux CLI**

---

## 🖥️ Platform
- **Coursera Virtual Machine (VMware-based Hadoop Environment)**
- HDFS and Hive pre-installed (Cloudera distribution)

---

## 📂 Dataset
- **Source URL**  
  https://www2.census.gov/programs-surveys/popest/datasets/2020-2024/counties/totals/co-est2024-alldata.csv
  used provided product_data.csv due to ssl issue

- **Data Format**: CSV  
- **Type**: Structured data  
- **Description**: US Census county-level population estimates  

---

## ❓ Problem Statement
The objective of this project is to:
1. Fetch data from a specified public URL.
2. Store the data reliably in **HDFS**.
3. Create a **Hive database and table** to query and visualize the data.
4. Validate data correctness after ingestion.
5. Optionally automate the process for future refreshes.

Key challenges include:
- Verifying external data accessibility.
- Identifying data format and schema.
- Managing HDFS storage.
- Creating Hive tables and loading data efficiently.

---

## 🧠 Approach Followed

### Step 1: Verify Data Accessibility
- Checked accessibility of the provided Census data URL.
- Attempted download using `wget` / `curl`.
- Encountered SSL connection issues on direct download from VM.

---

### Step 2: Prepare HDFS Directory
Created a dedicated directory in HDFS for project data:

```bash
hadoop fs -mkdir gayatri_guvi
Step 3: Upload Data to HDFS
Uploaded the CSV file into the HDFS project directory:

bash
hadoop fs -copyFromLocal product_data.csv gayatri_guvi
Verified successful upload:

bash
hadoop fs -ls gayatri_guvi
Step 4: Enter Hive Environment
Started Hive CLI from the terminal:

bash
hive
Step 5: Create Hive Database
Created a dedicated database for the project:

sql
CREATE DATABASE guvi_proj_6;
USE guvi_proj_6;
Step 6: Create Hive Table
Defined a structured Hive table based on the CSV schema:

sql
CREATE TABLE IF NOT EXISTS product_data (
    id INT,
    name STRING,
    price DOUBLE,
    city STRING,
    ownership STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;
Step 7: Load Data into Hive Table
Loaded data from HDFS into Hive:

sql
LOAD DATA INPATH '/user/training/gayatri_guvi/product_data.csv'
INTO TABLE product_data;
Step 8: Data Validation
Verified successful ingestion and data integrity:

sql
SELECT * FROM product_data;

✅ Results
Data successfully stored in HDFS
Hive database and table created
CSV data loaded and queried using HiveQL
End-to-end ingestion pipeline validated

🔄 Automation (Optional Enhancement)
Shell scripts can be used to:
Download data
Upload to HDFS
Load into Hive automatically
Enables scheduled or incremental data refreshes

📌 Key Learnings
Working with HDFS CLI commands
Designing Hive schemas for structured data
Managing data ingestion in distributed systems
Handling real-world issues like SSL download failures
End-to-end Hadoop ecosystem integration

👤 Author
Gayatri
