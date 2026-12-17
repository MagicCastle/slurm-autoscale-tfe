"""Module providing the class to interact with GitLab API"""

from os import environ
from json import dumps, loads

from urllib.parse import urljoin

from requests.exceptions import HTTPError

from .client import CloudClient, WorkspaceLock, resolve_api_url, PROXY_URL


GITLAB_API_URL = resolve_api_url("https://gitlab.com/api/v4/")

PROJECTS_API = urljoin(GITLAB_API_URL, "projects")
GITLAB_REF = environ.get("AUTOSCALER_GITLAB_REF", "main")

# GitLab tokens are prefixed with a type identifying the kind of token, with
# glpat- covering the personal and project access tokens used to drive the API.
GITLAB_TOKEN_PREFIXES = ("glpat-", "gldt-", "glptx-", "glrt-", "glcbt-")


class GitLabClient(CloudClient):
    """GitLabClient provides the same interface as TFEClient backed by the
    GitLab API:
    - retrieve a project CI/CD variable content
    - update a project CI/CD variable content
    - trigger a pipeline

    The workspace of a GitLabClient is the id of the project holding the
    CI/CD variables and running the pipelines.
    """

    def __init__(self, token, workspace, nretries=5, timeout=5, ref=None):
        self.project_api = "/".join((PROJECTS_API, str(workspace)))
        self.ref = GITLAB_REF if ref is None else ref
        super().__init__(
            GITLAB_API_URL, workspace, PROXY_URL, nretries=nretries, timeout=timeout
        )
        self.session.headers["PRIVATE-TOKEN"] = token

    def fetch_variable(self, var_name):
        """Get a CI/CD variable content. Return a dict with the variable key
        as id and the parsed variable content as value, or None when the
        variable does not exist.
        """
        url = "/".join((self.project_api, "variables", f"TF_VAR_{var_name}"))
        try:
            resp = self.get(url)
        except HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                return None
            raise
        data = resp.json()
        return {
            "id": data["key"],
            "value": loads(data["value"]),
        }

    def fetch_resources(self):
        """GitLab has no equivalent of the Terraform Cloud resources API, so
        no resources are reported and pipelines are triggered without
        target addresses.
        """
        return []

    def get_workspace_lock(self):
        """GitLab pipelines never lock the project, so the workspace lock is
        always reported as unlocked.
        """
        return WorkspaceLock(locked=False, type=None, id=None, last_update=None)

    def update_variable(self, var_id, value):
        """Update a CI/CD variable content, var_id being the variable key"""
        put_data = {
            "value": dumps(value),
        }
        url = "/".join((self.project_api, "variables", var_id))
        resp = self.put(url, json=put_data)
        return resp

    # pylint: disable=unused-argument
    def apply(self, message, targets, variables):
        """Trigger a pipeline on the project ref and return the id of the
        triggered pipeline. The message, the targets and the variables have
        no equivalent in GitLab and are ignored: variables are set as CI/CD
        variables through update_variable and are picked up by the pipeline
        when it runs.
        """
        pipeline_data = {
            "ref": self.ref,
        }
        url = "/".join((self.project_api, "pipeline"))
        resp = self.post(url, json=pipeline_data)
        return resp.json()["id"]

    def get_run_status(self, run_id):
        """Return the status of the pipeline identified by run_id"""
        url = "/".join((self.project_api, "pipelines", str(run_id)))
        resp = self.get(url)
        return resp.json()["status"]
