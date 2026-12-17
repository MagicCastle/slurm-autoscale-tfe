"""Module providing the class to interact with Terraform Cloud API"""

from json import dumps, loads
from datetime import datetime, timezone

from urllib.parse import urljoin

from .client import CloudClient, WorkspaceLock, resolve_api_url, PROXY_URL


TFE_API_URL = resolve_api_url("https://app.terraform.io/api/v2/")

WORKSPACE_API = urljoin(TFE_API_URL, "workspaces")
RUNS_API = urljoin(TFE_API_URL, "runs")
API_CONTENT = "application/vnd.api+json"


class TFEClient(CloudClient):
    """TFEClient provides functions to:
    - retrieve a Terraform Cloud variable content
    - update a Terraform cloud variable content
    - queue a run
    """

    def __init__(self, token, workspace, nretries=5, timeout=5):
        super().__init__(
            TFE_API_URL, workspace, PROXY_URL, nretries=nretries, timeout=timeout
        )
        self.session.headers["Accept"] = API_CONTENT
        self.session.headers["Content-Type"] = API_CONTENT
        self.session.headers["Authorization"] = f"Bearer {token}"

    def get_workspace_lock(self):
        """Return a WorkspaceLock named tuple with the workspace lock state
        (locked, type, id).
        """
        url = "/".join((WORKSPACE_API, self.workspace))
        resp = self.get(url)
        data = resp.json()["data"]
        if data["attributes"]["locked"]:
            lock_type = data["relationships"]["locked-by"]["data"]["type"]
            lock_id = data["relationships"]["locked-by"]["data"]["id"]
            last_update = datetime.strptime(
                data["attributes"]["updated-at"], "%Y-%m-%dT%H:%M:%S.%fZ"
            ).replace(tzinfo=timezone.utc)
            return WorkspaceLock(
                locked=True, type=lock_type, id=lock_id, last_update=last_update
            )
        return WorkspaceLock(locked=False, type=None, id=None, last_update=None)

    def fetch_variable(self, var_name):
        """Get a workspace variable content"""
        url = "/".join((WORKSPACE_API, self.workspace, "vars"))
        resp = self.get(url)
        data = resp.json()["data"]
        for var in data:
            if var["attributes"]["key"] == var_name:
                return {
                    "id": var["id"],
                    "value": loads(var["attributes"]["value"]),
                }
        return None

    def fetch_resources(self):
        """Get all resources from the workspace"""
        url = "/".join((WORKSPACE_API, self.workspace, "resources"))
        resources = []
        while url is not None:
            resp = self.get(url)
            json_ = resp.json()
            data = json_["data"]
            resources.extend(data)
            url = json_["links"]["next"]
        return resources

    def update_variable(self, var_id, value):
        """Update a workspace variable content"""
        patch_data = {
            "data": {
                "id": var_id,
                "attributes": {
                    "value": dumps(value),
                    "hcl": True,
                    "category": "terraform",
                },
                "type": "vars",
            }
        }
        url = "/".join((WORKSPACE_API, self.workspace, "vars", var_id))
        resp = self.patch(url, json=patch_data)
        return resp

    def apply(self, message, targets, variables):
        """Queue a workspace run"""
        run_data = {
            "data": {
                "type": "runs",
                "attributes": {
                    "message": message,
                    "target-addrs": targets,
                    "auto-apply": True,
                    "variables": variables,
                },
                "relationships": {
                    "workspace": {"data": {"type": "workspaces", "id": self.workspace}},
                },
            }
        }
        resp = self.post(RUNS_API, json=run_data)
        return resp.json()["data"]["id"]

    def get_run_status(self, run_id):
        """Return status of run"""
        url = "/".join((RUNS_API, run_id))
        resp = self.get(url)
        return resp.json()["data"]["attributes"]["status"]
