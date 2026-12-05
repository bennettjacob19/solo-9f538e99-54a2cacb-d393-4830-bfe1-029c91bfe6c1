"""Entry point for the sample /metrics target container."""
from __future__ import annotations

import os

from flask import Flask, jsonify

from .target import register_targets


def create_target_app() -> Flask:
    app = Flask(__name__)
    register_targets(app)
    return app


app = create_target_app()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("TARGET_PORT", "8001")))
