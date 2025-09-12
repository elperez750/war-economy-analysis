import requests
import pandas as pd
import os
from src.containers.utils.azure_utils import upload_to_blob, generate_blob_filename



START_YEAR = int(os.getenv("START_YEAR", 1990))
END_YEAR = int(os.getenv("END_YEAR", 2000))


def fetch_all_unhcr_data(start_year, end_year):
    all_data = []
    page = 1

    while True:
        params = {
            'coa_all': 'true',
            'coo_all': 'true',
            'yearFrom': start_year,
            'yearTo': end_year,
            'cf_type': 'ISO3',
            'page': page,
            'limit': 500
        }

        print(f"Fetching page {page}...")
        response = requests.get('https://api.unhcr.org/population/v1/population/', params=params)

        if response.status_code != 200:
            print(f"Error: {response.status_code}")
            break

        data = response.json()

        if not data.get('items') or len(data['items']) == 0:
            print("No more data")
            break

        all_data.extend(data['items'])
        print(f"Got {len(data['items'])} records from page {page}")

        # Check if there are more pages
        if len(data['items']) < 500:  # Last page
            break

        page += 1

    df = pd.DataFrame(all_data)
    processed_df = process_refugee_data(df)
    return processed_df



def process_refugee_data(df):
    df['refugees'] = pd.to_numeric(df['refugees'], errors='coerce').fillna(0)
    df['asylum_seekers'] = pd.to_numeric(df['asylum_seekers'], errors='coerce').fillna(0)
    df['idps'] = pd.to_numeric(df['idps'], errors='coerce').fillna(0)
    df['stateless'] = pd.to_numeric(df['stateless'], errors='coerce').fillna(0)

    processed_df = df.groupby(['year', 'coo_name', 'coo_iso']).agg({
        'refugees': 'sum',
        'asylum_seekers':'sum',
        'idps': 'sum',
        'stateless': 'sum'
    }).reset_index()


    return processed_df



def main():
    """Main execution function"""
    df = fetch_all_unhcr_data(START_YEAR, END_YEAR)
    filename = generate_blob_filename("unhcr", START_YEAR, END_YEAR)
    upload_to_blob(df, filename, "unhcr-data")




if __name__ == '__main__':
    main()