"""python -m pacer -- start the Pacer traffic scheduler on 127.0.0.1:6020."""
from __future__ import annotations

import uvicorn

from .config import Config
from .proxy import create_app


def main() -> None:
    cfg = Config.from_env()
    app = create_app(cfg)
    uvicorn.run(app, host=cfg.host, port=cfg.port,
                log_level="warning", access_log=False)


if __name__ == "__main__":
    main()
