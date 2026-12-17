"""Module providing the base class shared by the cloud backend clients"""

from collections import namedtuple
from os import environ
from urllib.parse import urljoin

from urllib3.util import Retry

from requests import Session
from requests.adapters import HTTPAdapter


# Not every cloud backend has a notion of a locked workspace, but every client
# must report it so callers can treat the backends uniformly.
WorkspaceLock = namedtuple("WorkspaceLock", ["locked", "type", "id", "last_update"])


def normalize_url(url):
    """Return url with a trailing '/' so urljoin works properly"""
    if url and url[-1] != '/':
        url = url + '/'
    return url


# The proxy is a property of the deployment, not of the backend, so a single
# AUTOSCALER_PROXY_URL is shared by every client.
PROXY_URL = normalize_url(environ.get("AUTOSCALER_PROXY_URL"))


def resolve_api_url(default):
    """Return the url of a backend API.

    AUTOSCALER_API_URL redirects whichever backend is in use, which keeps a
    single deployment pointing at one endpoint, while defaulting to the public
    API of the backend when it is unset.
    """
    return normalize_url(environ.get("AUTOSCALER_API_URL", default))


class CloudClient:
    """CloudClient provides the HTTP plumbing shared by the cloud backends:
    - a session retrying the requests failing with a transient error
    - rewriting of the API url when a proxy is configured
    - reporting of the backend and workspace a client acts on
    """

    def __init__(self, api_url, workspace, proxy_url=None, nretries=5, timeout=5):
        self.api_url = api_url
        self.workspace = workspace
        self.proxy_url = proxy_url
        self.timeout = timeout
        self.session = Session()
        self.session.mount(
            "https://",
            HTTPAdapter(
                max_retries=Retry(
                    total=nretries,
                    backoff_factor=0.1,
                    allowed_methods={"GET", "PATCH", "PUT", "POST"},
                )
            ),
        )

    def describe(self):
        """Return a string identifying the client class and its workspace"""
        return f"{type(self).__name__}({self.workspace})"

    def _overwrite_proxy_url(self, url):
        if self.proxy_url is not None:
            url = urljoin(self.proxy_url, url.removeprefix(self.api_url))
        return url

    def _request(self, method, url, json=None):
        """Send a request through the session, raising on HTTP error"""
        url = self._overwrite_proxy_url(url)
        resp = getattr(self.session, method)(url, json=json, timeout=self.timeout)
        resp.raise_for_status()
        return resp

    def get(self, url):
        """Make a GET request against the API"""
        return self._request("get", url)

    def patch(self, url, json):
        """Make a PATCH request against the API"""
        return self._request("patch", url, json=json)

    def put(self, url, json):
        """Make a PUT request against the API"""
        return self._request("put", url, json=json)

    def post(self, url, json):
        """Make a POST request against the API"""
        return self._request("post", url, json=json)
