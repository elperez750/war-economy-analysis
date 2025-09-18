import os
import io
from azure.storage.blob import BlobServiceClient
import pandas as pd


connection_string = os.getenv('AZURE_STORAGE_CONNECTION_STRING')

def upload_to_blob(df, blob_name, container_name):
    """Upload DataFrame to Azure Blob Storage as Parquet"""
    if not connection_string:
        print("No Azure storage connection string found")
        return False

    try:
        blob_service_client = BlobServiceClient.from_connection_string(connection_string)

        # Convert DataFrame to Parquet
        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer, index=False)
        parquet_buffer.seek(0)

        # Upload to blob
        blob_client = blob_service_client.get_blob_client(
            container=container_name,
            blob=blob_name
        )

        blob_client.upload_blob(parquet_buffer.getvalue(), overwrite=True)
        print(f"Successfully uploaded {blob_name}")
        return True

    except Exception as e:
        print(f"Failed to upload to blob storage: {e}")
        return False


def generate_blob_filename(source, start_year, end_year, data_type="data"):
    """Generate standardized filename for blob storage"""
    return f"{source}/{source}_{data_type}_{start_year}_{end_year}.parquet"


def convert_csv_to_list(df):
    return df['StateNum'].tolist()


def get_country_codes():
    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    blob_client = blob_service_client.get_blob_client(
        container='reference-data',
        blob='gw_codes.csv'
    )

    blob_data = blob_client.download_blob()
    df = pd.read_csv(io.BytesIO(blob_data.readall()))
    gw_code_list = convert_csv_to_list(df)
    return gw_code_list


