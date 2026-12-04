"""Git config helper routing build fetches through ``ucloud-stored``'s ``/github/`` proxy."""
from __future__ import annotations

GITHUB = "github.com"


def git_insteadof(proxy_url):
    """The environment that sends git's GitHub fetches through ``proxy_url`` (git 2.31+)."""
    base = proxy_url.rstrip("/") + "/github/"
    return {
        "GIT_CONFIG_COUNT": "2",
        "GIT_CONFIG_KEY_0": f"url.{base}.insteadOf",
        "GIT_CONFIG_VALUE_0": f"https://{GITHUB}/",
        "GIT_CONFIG_KEY_1": f"url.{base}.insteadOf",
        "GIT_CONFIG_VALUE_1": f"http://{GITHUB}/",
    }
