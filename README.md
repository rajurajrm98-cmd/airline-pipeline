# Airline Pipeline

An ETL pipeline for OpenFlights airline data, orchestrated with Apache Airflow.

## Pipeline stages

1. **Extract**: pulls the raw OpenFlights airline data
2. **Transform**: cleans and reshapes the data
3. **Quality checks**: validates the transformed data
4. **Load**: writes the final data to its destination

## Project structure

- `pipeline.py`: extract, transform, quality_checks and load functions
- `dags/airline_dag.py`: Airflow DAG that runs the four stages in order
- `.github/workflows`: CI workflow
- `requirements.txt`: Python dependencies

## Setup

    pip install -r requirements.txt

## Running

Place `dags/airline_dag.py` in your Airflow `dags` folder, then trigger the DAG from the Airflow UI.
