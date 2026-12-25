from pathlib import Path

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

import config


SCOPES = ["https://www.googleapis.com/auth/drive.file"]


def _service():
    creds_path = config.GDRIVE_CREDENTIALS_FILE
    if not creds_path or not Path(creds_path).exists():
        raise RuntimeError("GDRIVE_CREDENTIALS_FILE not set or missing")
    creds = service_account.Credentials.from_service_account_file(
        creds_path, scopes=SCOPES
    )
    return build("drive", "v3", credentials=creds, cache_discovery=False)


def _find_or_create_folder(service, folder_id):
    if not folder_id:
        raise RuntimeError("GDRIVE_FOLDER_ID not set")
    try:
        file = (
            service.files()
            .get(fileId=folder_id, fields="id,name,mimeType")
            .execute()
        )
        if file.get("mimeType") != "application/vnd.google-apps.folder":
            raise RuntimeError(f"{folder_id} is not a Google Drive folder")
        return file["id"]
    except Exception as exc:
        raise RuntimeError(f"Cannot access Drive folder {folder_id}: {exc}")


def _list_existing(service, folder_id, name):
    q = (
        f"'{folder_id}' in parents and name = '{name}' "
        "and trashed = false"
    )
    res = service.files().list(q=q, fields="files(id,name)").execute()
    return res.get("files", [])


def upload_file(local_path, folder_id):
    service = _service()
    target_folder = _find_or_create_folder(service, folder_id)
    name = local_path.name
    existing = _list_existing(service, target_folder, name)

    media = MediaFileUpload(str(local_path), resumable=True)
    if existing:
        file_id = existing[0]["id"]
        service.files().update(fileId=file_id, media_body=media).execute()
        return file_id, "updated"
    else:
        file = (
            service.files()
            .create(
                body={"name": name, "parents": [target_folder]},
                media_body=media,
                fields="id",
            )
            .execute()
        )
        return file.get("id"), "created"


def upload_day(trading_date, folder_id=None):
    date_dir = config.DATA_DIR / trading_date.isoformat()
    if not date_dir.exists():
        return []

    folder_id = folder_id or config.GDRIVE_FOLDER_ID
    if not folder_id:
        raise RuntimeError("GDRIVE_FOLDER_ID not set")

    uploaded = []
    for path in sorted(date_dir.iterdir()):
        if path.is_file() and path.suffix in (".csv", ".parquet", ".duckdb"):
            file_id, status = upload_file(path, folder_id)
            uploaded.append((path.name, file_id, status))
    return uploaded
