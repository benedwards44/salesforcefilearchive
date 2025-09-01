#!/usr/bin/env python3
import os
import hashlib
import logging
from datetime import datetime
import time

from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

import requests
from simple_salesforce import Salesforce
from azure.storage.blob import BlobServiceClient, ContentSettings

SF_USERNAME="XXX"
SF_PASSWORD="XXX"
SF_SECURITY_TOKEN="XXX"

AZURE_STORAGE_CONNECTION_STRING="XXX"
AZURE_CONTAINER="files"

# ---------- Config & Logging ----------

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("sf-file-export")

# ---------- Helpers ----------

def isoformat_z(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")

def sha256_hex(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()

# ---------- Salesforce Auth ----------

def sf_login():
    sf_username = SF_USERNAME
    sf_password = SF_PASSWORD
    # Some orgs require PASSWORD+TOKEN; others accept password and token separately with simple_salesforce.
    sf_security_token = SF_SECURITY_TOKEN

    logger.info("Authenticating to Salesforce as %s", sf_username)
    sf = Salesforce(
        username=sf_username,
        password=sf_password,
        security_token=sf_security_token or None,
        domain=os.environ.get("SF_DOMAIN", "login")  # use "test" for sandboxes, "login" for prod
    )
    logger.info("Salesforce login successful. API version: %s", sf.sf_version)
    return sf

# ---------- Azure Blob ----------

def azure_client():
    conn = AZURE_STORAGE_CONNECTION_STRING
    container = AZURE_CONTAINER
    bsc = BlobServiceClient.from_connection_string(conn)
    container_client = bsc.get_container_client(container)
    try:
        container_client.create_container()  # idempotent; will 409 if exists, which we ignore
    except Exception as e:
        if "ContainerAlreadyExists" not in str(e):
            raise
    return container_client

@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, min=1, max=20),
       retry=retry_if_exception_type(Exception))
def azure_upload(container_client, blob_path: str, stream, length: int, content_type: str):
    # Use upload_blob with overwrite to allow re-runs
    logger.info("Uploading to Azure: %s (%s bytes)", blob_path, length)
    
    result = container_client.upload_blob(
        name=blob_path,
        data=stream,
        length=length,
        overwrite=True,
        content_settings=ContentSettings(content_type=content_type or "application/octet-stream")
    )
    return result.url

# ---------- Salesforce Queries ----------
def fetch_binary(sf: Salesforce, url_path: str) -> requests.Response:
    """GET a raw binary endpoint under /services/data/... returning the response object (streaming)."""
    url = sf.base_url + url_path.lstrip("/")
    headers = {"Authorization": f"Bearer {sf.session_id}"}
    resp = sf.session.get(url, headers=headers, stream=True)
    resp.raise_for_status()
    return resp

# ---------- Export Logic ----------

def export_files(sf: Salesforce, container_client):

    # Pull Cases older than cutoff by CreatedDate (adjust to ClosedDate if you prefer)
    soql = f"""
        SELECT Id, ContentDocumentId, PathOnClient, Title, FileExtension, FirstPublishLocationId, FirstPublishLocation.Type, ContentSize
        FROM ContentVersion
        WHERE FirstPublishLocationId != null
        AND FirstPublishLocation.Type IN ('EmailMessage')
        AND CreatedDate < 2024-08-01T00:00:00Z
        AND ContentSize != 0
        ORDER BY ContentSize DESC
    """.strip()

    for f in sf.query_all_iter(soql):

        file_size = f["ContentSize"] / 1000 / 1000

        logger.info('\n\n------Starting File------\n\n')
        logger.info('File is %smb', file_size)

        doc_id = f["ContentDocumentId"]
        ver_id = f["Id"]
        file_path = f["PathOnClient"]
        parent_record_id = f["FirstPublishLocationId"]
        parent_record_type = f["FirstPublishLocation"]["Type"]
        filename = f"{file_path}"

        if parent_record_type == 'EmailMessage':
            email_message_record = sf.EmailMessage.get(parent_record_id)
            parent_record_id = email_message_record["RelatedToId"]

        try:
            logger.info('Downloading file...')
            resp = fetch_binary(sf, f"/sobjects/ContentVersion/{ver_id}/VersionData")
        except Exception as e:
            logger.error("Failed to fetch ContentVersion %s: %s", ver_id, e)
            continue

        logger.info('File downloaded.')

        content_type = resp.headers.get("Content-Type", "application/octet-stream")
        length = int(resp.headers.get("Content-Length") or "0")

        blob_path = f"{parent_record_id}/{safe_name(filename)}"

        logger.info('Starting upload to Azure.')
        
        # Stream to Azure without loading whole file in memory
        blob_url = azure_upload(container_client, blob_path, resp.raw, length if length > 0 else None, content_type)

        logger.info('Finished upload to Azure.')
        logger.info("Blob Url %s", blob_url)
        logger.info('Creating new Content Version in Salesforce.')
        
        # Create new doc
        result = sf.ContentVersion.create({
            "Title": f["Title"],
            "ContentUrl": blob_url,
            "FirstPublishLocationId": parent_record_id
        })

        if result.get('errors'):
            logger.error("Error creating Salesforce File %s", result.get('errors'))
            continue

        logger.info('Successfully created new ContentVersion.')

        # Delete old doc
        sf.ContentDocument.delete(doc_id)

        logger.info('\n\n------Finishing File------\n\n')

def safe_name(s: str) -> str:
    # Keep it simple & cross-platform safe
    bad = '<>:"/\\|?*\n\r\t'
    cleaned = "".join("_" if ch in bad else ch for ch in s).strip()
    # Limit very long names
    return cleaned[:180] if len(cleaned) > 180 else cleaned

# ---------- CLI ----------

def main():
    sf = sf_login()
    container_client = azure_client()
    export_files(sf, container_client)

if __name__ == "__main__":
    main()
