
import json
import os
from typing import Any, Dict

from dagster import OpExecutionContext, get_dagster_logger
from dotenv import load_dotenv

from canvas import APIClient

load_dotenv()


def get_connection_info() -> Dict[str, Any]:
    """Get Canvas API connection info"""
    return {
        "dataSource": {
            "parameters": {
                "hostName": "https://evisions.instructure.com/",
                "accountId": os.getenv("CANVAS_ACCOUNT_ID", "1")
            }
        },
        "credentials": {
            "bearerToken": {
                "secrets": {
                    "bearerToken": {
                        "value": os.getenv("CANVAS_API_TOKEN")
                    }
                }
            }
        }
    }


def get_canvas_api_client() -> APIClient:
    """Initialize Canvas API client connection"""
    logger = get_dagster_logger()
    connection_info = get_connection_info()
    hostname = connection_info["dataSource"]["parameters"]["hostName"]
    account_id = connection_info["dataSource"]["parameters"]["accountId"]
    logger.info(f"Initializing Canvas API client for {hostname} (Account: {account_id})")
    api_client = APIClient(connection_info)
    logger.info("Canvas API client initialized successfully")
    return api_client


def log_json_results(context: OpExecutionContext, data: Any, endpoint_name: str, sample_count: int = 1) -> None:
    """Log JSON results with specified number of sample records"""
    logger = get_dagster_logger()

    if isinstance(data, list) and len(data) > 0:
        logger.info(f"=== {endpoint_name} Sample Results ===")
        logger.info(f"Total records: {len(data)}")

        # Log sample records
        sample_size = min(sample_count, len(data))
        for i in range(sample_size):
            logger.info(f"Sample record {i + 1}:")
            logger.info(json.dumps(data[i], indent=2, default=str))

        if len(data) > sample_count:
            logger.info(f"... and {len(data) - sample_count} more records")
    elif isinstance(data, dict):
        logger.info(f"=== {endpoint_name} Result ===")
        logger.info(json.dumps(data, indent=2, default=str))
    else:
        logger.info(f"=== {endpoint_name} Result ===")
        logger.info(f"Data type: {type(data)}, Value: {data}")
