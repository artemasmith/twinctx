"""One explicit TwinCtx request over stdin to a private Honcho v3 workspace."""

import hashlib
import json
import os
import re
import stat
import sys
import urllib.request
from urllib.parse import urlsplit


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def field(data, name, limit):
    value = data[name]
    if (
        not isinstance(value, str)
        or not value.strip()
        or "\0" in value
        or len(value.encode()) > limit
    ):
        raise ValueError(name)
    return value


def run(config, request):
    url = config["url"].rstrip("/")
    parsed = urlsplit(url)
    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or parsed.path
        or parsed.query
        or parsed.fragment
        or parsed.username
    ):
        raise ValueError("endpoint")
    workspace = config["workspace"]
    if not re.fullmatch("[a-zA-Z0-9_-]{1,64}", workspace):
        raise ValueError("workspace")
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def post(path, data):
        req = urllib.request.Request(
            url + "/v3/workspaces/" + workspace + path,
            data=json.dumps(data).encode(),
            headers={
                "Authorization": "Bearer " + config["token"],
                "Content-Type": "application/json",
            },
        )
        with client.open(req, timeout=12) as response:
            return json.loads(response.read(262144))

    project = field(request, "project_id", 256)
    session = hashlib.sha256(project.encode()).hexdigest()
    if request["op"] == "save":
        text = field(request, "text", 4096)
        created = post("/sessions", {"id": session, "peers": {"owner": {}}})
        if created["id"] != session:
            raise ValueError("session")
        (row,) = post(
            "/sessions/" + session + "/messages",
            {"messages": [{"peer_id": "owner", "content": text}]},
        )
        if row["session_id"] != session or row["content"] != text:
            raise ValueError("receipt")
        return {"source": "honcho", "saved": True, "id": field(row, "id", 256)}
    if request["op"] != "search":
        raise ValueError("op")
    rows = post(
        "/search",
        {
            "query": field(request, "query", 4096),
            "filters": {"session_id": session},
            "limit": 3,
        },
    )
    if not isinstance(rows, list):
        raise ValueError("response")
    hits = []
    for row in rows:
        if row.get("session_id") == session:
            hits.append(
                {
                    "id": field(row, "id", 256),
                    "text": field(row, "content", 4096),
                    "project_id": project,
                }
            )
            if len(hits) == 3:
                break
    return {"source": "honcho", "hits": hits}


if __name__ == "__main__":
    try:
        fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd) as stream:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_mode & 0o077
                or info.st_uid != os.getuid()
            ):
                raise ValueError("permissions")
            cfg = json.load(stream)
        print(json.dumps(run(cfg, json.loads(sys.stdin.buffer.read(65536)))))
    except Exception:
        sys.exit("Honcho unavailable")
