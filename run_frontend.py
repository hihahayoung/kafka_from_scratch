#!/usr/bin/env python3
"""Script to run the Frontend server independently."""

import os
import sys
import signal
from flask import Flask, render_template, redirect, url_for
from flask_cors import CORS

# Get the project root directory
PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))

# Create Flask app with frontend paths
app = Flask(
    __name__,
    static_folder=os.path.join(PROJECT_ROOT, 'frontend', 'static'),
    template_folder=os.path.join(PROJECT_ROOT, 'frontend', 'templates')
)
CORS(app)


def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully."""
    print("\n\nShutting down Frontend server...")
    sys.exit(0)


# Routes
@app.route('/')
def index():
    """Redirect to dashboard."""
    return redirect(url_for('dashboard'))


@app.route('/dashboard')
def dashboard():
    """Render dashboard page."""
    return render_template('dashboard.html')


@app.route('/playground')
def playground():
    """Render playground page."""
    return render_template('playground.html')


def main():
    """Run the Frontend server."""
    print("=" * 60)
    print("STARTING FRONTEND SERVER")
    print("=" * 60)

    # Register signal handler
    signal.signal(signal.SIGINT, signal_handler)

    port = 3000

    print(f"\nFrontend Information:")
    print(f"  - Host: localhost")
    print(f"  - Port: {port}")

    print(f"\nPages:")
    print(f"  http://localhost:{port}/           - Redirect to Dashboard")
    print(f"  http://localhost:{port}/dashboard  - Monitoring Dashboard")
    print(f"  http://localhost:{port}/playground - Interactive Playground")

    print(f"\nBackend Services (must be running separately):")
    print(f"  - Broker Cluster: ports 5001, 5002, 5003")
    print(f"  - Consumer Group Coordinator: port 6001")

    print("\nPress Ctrl+C to stop")
    print("-" * 60)

    try:
        app.run(
            host='0.0.0.0',
            port=port,
            debug=False,
            use_reloader=False
        )
    except KeyboardInterrupt:
        print("\n\nShutting down...")
    print("Frontend server stopped")


if __name__ == "__main__":
    main()
