"""
Extract DHIS2 Data Elements
=======================
This script pulls data elements from a DHIS2 instance and optionally stores them in PostgreSQL.

Author: Daniel Maangi
"""


from datetime import datetime, timedelta
import requests
from requests.auth import HTTPBasicAuth
import json


def dhis2_data_elements():
    """
    DAG to extract data elements from DHIS2.
    
    Configuration required (set in Airflow UI -> Admin -> Variables):
    - dhis2_url: Your DHIS2 instance URL (e.g., https://play.dhis2.org/2.40.0)
    - dhis2_username: DHIS2 username
    - dhis2_password: DHIS2 password
    """
    
    # Task 1: Create table for storing data elements (optional)
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres",
        sql="""
            CREATE TABLE IF NOT EXISTS dhis2_data_elements (
                id VARCHAR(255) PRIMARY KEY,
                name VARCHAR(500),
                short_name VARCHAR(255),
                code VARCHAR(255),
                value_type VARCHAR(100),
                aggregation_type VARCHAR(100),
                domain_type VARCHAR(100),
                created TIMESTAMP,
                last_updated TIMESTAMP,
                extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """
    )
    

    def fetch_data_elements(config: dict) -> list:
        """
        Fetch all data elements from DHIS2 with pagination support.
        """
        dhis2_url = config["url"]
        username = config["username"]
        password = config["password"]
        
        all_data_elements = []
        page = 1
        page_size = 100
        
        print(f"Fetching data elements from: {dhis2_url}")
        
        while True:
            # DHIS2 API endpoint for data elements
            url = f"{dhis2_url}/api/dataElements.json"
            params = {
                "paging": "true",
                "page": page,
                "pageSize": page_size,
                "fields": "id,name,shortName,code,valueType,aggregationType,domainType,created,lastUpdated"
            }
            
            try:
                response = requests.get(
                    url,
                    auth=HTTPBasicAuth(username, password),
                    params=params,
                    timeout=60
                )
                response.raise_for_status()
                
                data = response.json()
                data_elements = data.get("dataElements", [])
                
                if not data_elements:
                    break
                
                all_data_elements.extend(data_elements)
                print(f"Fetched page {page}: {len(data_elements)} data elements")
                
                # Check if there are more pages
                pager = data.get("pager", {})
                if page >= pager.get("pageCount", 1):
                    break
                
                page += 1
                
            except requests.exceptions.RequestException as e:
                print(f"Error fetching data elements: {str(e)}")
                raise
        
        print(f"Total data elements fetched: {len(all_data_elements)}")
        return all_data_elements
    
    
    def process_data_elements(data_elements: list) -> str:
        """
        Process and save data elements to a CSV file.
        """
        import csv
        from datetime import datetime
        
        if not data_elements:
            print("No data elements to process")
            return None
        
        csv_file = "/tmp/dhis2_data_elements.csv"
        
        # Define CSV headers
        headers = [
            "id", "name", "short_name", "code", "value_type",
            "aggregation_type", "domain_type", "created", "last_updated"
        ]
        
        with open(csv_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=headers)
            writer.writeheader()
            
            for element in data_elements:
                row = {
                    "id": element.get("id", ""),
                    "name": element.get("name", ""),
                    "short_name": element.get("shortName", ""),
                    "code": element.get("code", ""),
                    "value_type": element.get("valueType", ""),
                    "aggregation_type": element.get("aggregationType", ""),
                    "domain_type": element.get("domainType", ""),
                    "created": element.get("created", ""),
                    "last_updated": element.get("lastUpdated", "")
                }
                writer.writerow(row)
        
        print(f"Processed {len(data_elements)} data elements to {csv_file}")
        return csv_file
    
    
    def store_to_postgres(csv_file: str):
        """
        Store data elements to PostgreSQL database.
        """
        if not csv_file:
            print("No CSV file to store")
            return
        
        try:
            hook = PostgresHook(postgres_conn_id="postgres")
            
            # Truncate table before inserting (or use UPSERT logic)
            hook.run("TRUNCATE TABLE dhis2_data_elements")
            
            # Copy data from CSV
            hook.copy_expert(
                sql="COPY dhis2_data_elements (id, name, short_name, code, value_type, aggregation_type, domain_type, created, last_updated) FROM STDIN WITH CSV HEADER",
                filename=csv_file
            )
            
            # Get count
            result = hook.get_first("SELECT COUNT(*) FROM dhis2_data_elements")
            count = result[0] if result else 0
            
            print(f"Successfully stored {count} data elements in PostgreSQL")
            
        except Exception as e:
            print(f"Error storing to PostgreSQL: {str(e)}")
            raise
    
    
    def log_summary(data_elements: list):
        """
        Log a summary of the extracted data elements.
        """
        print("\n" + "="*60)
        print("DHIS2 DATA ELEMENTS EXTRACTION SUMMARY")
        print("="*60)
        print(f"Total data elements extracted: {len(data_elements)}")
        
        if data_elements:
            # Count by value type
            value_types = {}
            for element in data_elements:
                vtype = element.get("valueType", "Unknown")
                value_types[vtype] = value_types.get(vtype, 0) + 1
            
            print("\nBreakdown by Value Type:")
            for vtype, count in sorted(value_types.items(), key=lambda x: x[1], reverse=True):
                print(f"  {vtype}: {count}")
            
            print("\nSample data elements (first 5):")
            for i, element in enumerate(data_elements[:5], 1):
                print(f"  {i}. {element.get('name')} (ID: {element.get('id')})")
        
        print("="*60 + "\n")
    
    # Define task dependencies
    config = check_dhis2_connection()
    data_elements = fetch_data_elements(config)
    csv_file = process_data_elements(data_elements)
    
