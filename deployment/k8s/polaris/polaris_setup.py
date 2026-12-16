"""Create the Polaris catalog for GNIP if it does not exist (run by the polaris-setup Job; idempotent).

The catalog stores tables under s3://gnip-lakehouse/warehouse on MinIO. Polaris does not vend credentials
(stsUnavailable: MinIO, and Spark brings its own S3 credentials), and DROP TABLE ... PURGE is allowed
(the reprocessing demo drops its replay tables). Standard library only.
"""
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

URL = os.environ["POLARIS_URL"]
CATALOG = os.environ["CATALOG"]


def call(method: str, path: str, token: str | None = None, body: dict | None = None,
         form: dict | None = None) -> tuple[int, dict]:
    data, headers = None, {"Polaris-Realm": "POLARIS"}
    if form is not None:
        data = urllib.parse.urlencode(form).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    elif body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(URL + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, {"raw": raw.decode(errors="replace")}


def main() -> int:
    status, tok = call("POST", "/api/catalog/v1/oauth/tokens", form={
        "grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL",
        "client_id": os.environ["POLARIS_ROOT_CLIENT_ID"], "client_secret": os.environ["POLARIS_ROOT_CLIENT_SECRET"]})
    if status != 200:
        print(f"token request failed: {status} {tok}", file=sys.stderr)
        return 1
    token = tok["access_token"]

    status, existing = call("GET", f"/api/management/v1/catalogs/{CATALOG}", token)
    if status == 200:
        print(f"catalog {CATALOG} exists: {json.dumps(existing.get('storageConfigInfo', {}))}")
        return 0
    body = {"catalog": {
        "type": "INTERNAL", "name": CATALOG,
        "properties": {"default-base-location": os.environ["WAREHOUSE"],
                       "polaris.config.drop-with-purge.enabled": "true"},
        "storageConfigInfo": {
            "storageType": "S3", "allowedLocations": [os.environ["WAREHOUSE"]],
            "endpoint": os.environ["S3_ENDPOINT"], "endpointInternal": os.environ["S3_ENDPOINT"],
            "pathStyleAccess": True, "stsUnavailable": True, "region": os.environ["S3_REGION"]}}}
    status, created = call("POST", "/api/management/v1/catalogs", token, body=body)
    if status not in (200, 201):
        print(f"catalog creation failed: {status} {created}", file=sys.stderr)
        return 1
    print(f"catalog {CATALOG} created: {json.dumps(created.get('storageConfigInfo', {}))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
