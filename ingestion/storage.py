"""Write one file to the landing zone. Every write replaces the file, so a rerun never creates a duplicate.

Today this writes to a local folder. Segment 7 adds Azure Data Lake (abfss://) paths.
"""

from pathlib import Path


def write_bytes(path: str, data: bytes) -> str:
    if path.startswith("abfss://"):
        raise NotImplementedError("ADLS writes are added in Segment 7; use PIPELINE_ENV=local for now")
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_bytes(data)
    tmp.replace(target)  # atomic: a reader never sees half a file
    return path
