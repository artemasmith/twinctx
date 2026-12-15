"""One explicit TwinCtx request over stdin to a private Honcho v3 workspace."""

import fcntl
import hashlib
import math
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


def closest(client, endpoint, query, hits):
    """Honcho supplies candidates, E5 checks the absolute relevance of the best one."""
    if not hits:
        return []
    inputs = [query] + [h["text"] for h in hits]
    request = urllib.request.Request(
        endpoint,
        data=json.dumps(
            {
                "input": inputs,
                "model": "multilingual-e5-small",
                "encoding_format": "float",
            }
        ).encode(),
        headers={"Content-Type": "application/json"},
    )
    with client.open(request, timeout=3) as resp:
        rows = sorted(json.loads(resp.read(262144))["data"], key=lambda r: r["index"])
    if [r["index"] for r in rows] != list(range(len(inputs))):
        raise ValueError("embedding response")
    vectors = []
    for row in rows:
        v = row["embedding"]
        norm = math.hypot(*v)
        if not norm or not math.isfinite(norm):
            raise ValueError("invalid vector")
        vectors.append([x / norm for x in v])
    scores = [
        sum(a * b for a, b in zip(vectors[0], vec, strict=True)) for vec in vectors[1:]
    ]
    best = max(range(len(scores)), key=scores.__getitem__)
    return [hits[best]] if scores[best] >= 0.83 else []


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
    op = request["op"]
    if op in ("capture", "recall") and project != "owner-dialog-v1":
        raise ValueError("dialog project")
    if op in ("save", "capture"):
        text = field(request, "text", 4096)
        created = post("/sessions", {"id": session, "peers": {"owner": {}}})
        if created["id"] != session:
            raise ValueError("session")
        path = "/sessions/" + session + "/messages"
        message = {"peer_id": "owner", "content": text}
        if op == "capture":
            # The CLI holds an exclusive lock on the endpoint file for the check and insert.
            tag = {"dialog_sha": hashlib.sha256(text.encode()).hexdigest()}
            message["metadata"] = tag
            previous = post(path + "/list", {"filters": {"metadata": tag}})
            for existing in previous["items"]:
                if existing["session_id"] == session and existing["content"] == text:
                    return {
                        "source": "honcho",
                        "saved": True,
                        "id": field(existing, "id", 256),
                    }
        (row,) = post(path, {"messages": [message]})
        if row["session_id"] != session or row["content"] != text:
            raise ValueError("receipt")
        return {"source": "honcho", "saved": True, "id": field(row, "id", 256)}
    if op not in ("search", "recall"):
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
    if op == "recall":
        hits = closest(client, config["embedding_url"], request["query"], hits)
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
            payload = json.loads(sys.stdin.buffer.read(65536))
            if payload.get("op") == "capture":
                fcntl.flock(fd, fcntl.LOCK_EX)
            print(json.dumps(run(cfg, payload)))
    except Exception:
        sys.exit("Honcho unavailable")
