"""The made-up API, served over real HTTP on this computer, so that the code
that makes requests is tested by making requests."""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from cspipeline.sample import SampleApi


class LocalApi:
    """Starts a web server on a free port and answers with a SampleApi.

        with LocalApi(opinions=30) as api:
            api.base_url        # http://127.0.0.1:<port>/v4
            api.sample          # the SampleApi behind it
            api.headers         # the headers of each request received
    """

    def __init__(self, **sample_settings) -> None:
        self.headers: list[dict] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:       # noqa: N802 (the name http.server expects)
                outer.headers.append(dict(self.headers))
                status, body, headers = outer.sample.handle(f"http://{self.headers['Host']}{self.path}")
                payload = (json.dumps(body) if isinstance(body, (dict, list)) else str(body)).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json" if isinstance(body, (dict, list)) else "text/html")
                self.send_header("Content-Length", str(len(payload)))
                for name, value in headers.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args) -> None:
                pass        # keep the test output quiet

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.address = f"http://127.0.0.1:{self._server.server_address[1]}"
        self.base_url = f"{self.address}/v4"
        self.sample = SampleApi(base_url=self.base_url, **sample_settings)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> "LocalApi":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)
