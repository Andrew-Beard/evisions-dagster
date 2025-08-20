
import json
import os

import pandas as pd
from dotenv import load_dotenv

load_dotenv()


def get_db_connection_string() -> str:
    """Get PostgreSQL connection string"""
    return f"postgresql://{os.getenv('POSTGRES_USER', 'postgres')}:{os.getenv('POSTGRES_PASSWORD', 'password')}@{os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB', 'canvas_data')}"


def normalize_json_data(data):
    """
    Normalize JSON data to handle nested objects and arrays
    Convert dict/list values to JSON strings
    """
    if isinstance(data, list):
        return [normalize_json_data(item) for item in data]
    elif isinstance(data, dict):
        normalized = {}
        for key, value in data.items():
            if isinstance(value, (dict, list)):
                # Convert nested objects/arrays to JSON strings
                normalized[key] = json.dumps(value, default=str)
            elif pd.isna(value) or value is None:
                normalized[key] = None
            else:
                normalized[key] = value
        return normalized
    else:
        return data


def prepare_dataframe_for_db(df):
    """
    Prepare DataFrame for database insertion by handling complex data types
    """
    # Create a copy to avoid modifying original data
    df_copy = df.copy()

    for column in df_copy.columns:
        # Check if column contains dict or list objects
        if df_copy[column].dtype == 'object':
            # Convert complex objects to JSON strings
            df_copy[column] = df_copy[column].apply(
                lambda x: json.dumps(x, default=str) if isinstance(x, (dict, list)) else x
            )

    return df_copy
