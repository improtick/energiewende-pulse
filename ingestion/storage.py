"""Write one file to the landing zone. Every write replaces the file, so a rerun never creates a duplicate.

- local path (./data/landing/...): written atomically on your Mac
- /Volumes/<catalog>/<schema>/<volume>/...: a Unity Catalog volume, when the job runs on Databricks
- abfss://<container>@<account>.dfs.core.windows.net/<path>: uploaded to Azure Data Lake Storage Gen2.
  Authentication uses DefaultAzureCredential: your `az login` on the Mac, or a service principal from
  AZURE_CLIENT_ID / AZURE_TENANT_ID / AZURE_CLIENT_SECRET (Airflow, CI). No storage keys anywhere.
"""

import re
from pathlib import Path

ABFSS = re.compile(r"^abfss://(?P<container>[^@]+)@(?P<account>[^.]+)\.dfs\.core\.windows\.net/(?P<path>.+)$")


def parse_abfss(url: str) -> tuple[str, str, str]:
    """abfss://landing@acct.dfs.core.windows.net/dev/x.parquet -> ("acct", "landing", "dev/x.parquet")"""
    match = ABFSS.match(url)
    if not match:
        raise ValueError(f"not an ADLS Gen2 URL: {url}")
    return match["account"], match["container"], match["path"]


def _upload_adls(url: str, data: bytes) -> None:
    from azure.identity import DefaultAzureCredential  # imported here so local runs never need Azure
    from azure.storage.filedatalake import DataLakeServiceClient

    account, container, path = parse_abfss(url)
    service = DataLakeServiceClient(f"https://{account}.dfs.core.windows.net", credential=DefaultAzureCredential())
    file = service.get_file_system_client(container).get_file_client(path)
    file.upload_data(data, overwrite=True)  # folders are created automatically


def write_bytes(path: str, data: bytes) -> str:
    if path.startswith("abfss://"):
        _upload_adls(path, data)
        return path
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if path.startswith("/Volumes/"):  # Unity Catalog volume on Databricks: one plain write, no rename needed
        target.write_bytes(data)
        return path
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_bytes(data)
    tmp.replace(target)  # atomic: a reader never sees half a file
    return path
