"""Resolve only the configured Unity Catalog volume for Auto Loader receipts."""
import re


def managed_root(catalog, schema, volume, *, client=None):
    """Return the AWS managed-volume key prefix, never a suffix inferred from files."""
    name = f"{catalog}.{schema}.{volume}"
    if client is None:
        from databricks.sdk import WorkspaceClient
        client = WorkspaceClient()
    info = client.volumes.read(name)
    if (info.full_name or "").casefold() != name.casefold():
        raise ValueError("Unexpected landing volume identity")
    if getattr(info.volume_type, "value", info.volume_type) != "MANAGED":
        return None
    identity = info.volume_id
    if not isinstance(identity, str) or not re.fullmatch(
            r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", identity):
        raise ValueError("Invalid landing volume identity")
    uri = (info.storage_location or "").rstrip("/")
    if not uri.startswith("s3://"):
        return None
    key = uri.removeprefix("s3://")
    if (not key.endswith("/volumes/" + identity)
            or not all(re.fullmatch(r"[a-zA-Z0-9._-]+", part) and part not in (".", "..")
                       for part in key.split("/"))):
        raise ValueError("Unverified managed volume root")
    return key
