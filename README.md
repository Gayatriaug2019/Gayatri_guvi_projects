# Mini project 1 (google colab)

# 📊 Comprehensive ETL Workflow with Python

## 📌 Project Overview
This project implements a complete **Extract, Transform, Load (ETL)** workflow using **Python** on **Google Colab**.  
The ETL pipeline extracts data from multiple file formats (**CSV, JSON, XML**), performs necessary transformations to standardize the data, and loads the transformed output into a structured CSV file for further processing or database ingestion.

The project demonstrates core **Data Engineering concepts**, including multi-source ingestion, unit conversion, logging, and workflow monitoring.

---

## 🧰 Technologies & Libraries Used
- **Programming Language:** Python  
- **Execution Platform:** Google Colab  
- **Data Formats:** CSV, JSON, XML  

### Python Libraries
- `xml.etree.ElementTree` – XML data parsing  
- `requests` – Downloading remote dataset  
- `zipfile`, `io` – Extracting ZIP files  
- `pandas` – Data manipulation and transformation  
- `os` – File and directory handling  
- `json` – JSON data processing  
- `time`, `datetime` – Timestamp generation  
- `logging` – ETL process logging and monitoring  

---

## 🎯 Project Objectives
By completing this project, the following objectives are achieved:
- Extract data from **CSV, JSON, and XML** files
- Combine data from multiple formats into a unified DataFrame
- Transform measurement units:
  - Height from **inches to meters**
  - Weight from **pounds to kilograms**
- Load the transformed data into a CSV file
- Log each stage of the ETL process with timestamps

---

## 📂 Project Structure
etl_project/
│
├── source/ # Extracted CSV, JSON, XML files
├── transformed_data.csv # Final ETL output
├── my_log_file.log # ETL execution logs
├── Mini Project 1.ipynb # Google Colab notebook
└── README.md # Project documentation

## 🛠️ ETL Workflow

Data Source link = https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBMDeveloperSkillsNetwork-PY0221EN-SkillsNetwork/labs/module%206/Lab%20-%20Extract%20Transform%20Load/data/source.zip

1️⃣ Extraction Phase
CSV files are read using pandas
JSON files are loaded and normalized
XML files are parsed using ElementTree
Data from all sources is merged into a single DataFrame

## 2️⃣ Transformation Phase
The following transformations are applied:
Convert height from inches to meters
Convert weight from pounds to kilograms
These transformations ensure consistent and standardized data for analytics and storage.

## 3️⃣ Loading Phase
The transformed dataset is saved as:
transformed_data.csv
This file can be used for database loading or further analytical processing

## 4️⃣ Logging & Monitoring
Logging is implemented using Python’s logging module
Each ETL phase (Extract, Transform, Load) is logged with timestamps
Logs are stored in:
my_log_file.txt

## ▶️ How to Run the Project (Google Colab)
Open Google Colab
Upload the notebook (etl_pipeline.ipynb)
Install required dependencies (if needed)
Run all cells sequentially
Verify output files:
transformed_data.csv
my_log_file.txt

## 📄 Sample Log Output
2025-01-12 11:10:02 - INFO - ETL Process Started
2025-01-12 11:10:03 - INFO - Extraction Phase Completed
2025-01-12 11:10:04 - INFO - Transformation Phase Completed
2025-01-12 11:10:05 - INFO - Loading Phase Completed
2025-01-12 11:10:05 - INFO - ETL Process Completed Successfully

## 🚀 Future Enhancements
Load data into PostgreSQL / MySQL
Store raw and processed data in AWS S3
Orchestrate ETL using Apache Airflow
Add data validation and exception handling
Containerize the pipeline using Docker

## 👤 Author

Gayatri
Python Backend Engineer | Aspiring Data Engineer
