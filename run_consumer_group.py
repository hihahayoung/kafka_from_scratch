#!/usr/bin/env python3
"""Script to run the Consumer Group Coordinator."""

import sys
import signal
from config.consumer_group_config import CONSUMER_GROUP_CONFIG
from src.consumer_group.coordinator import ConsumerGroupCoordinator
from src.consumer_group.coordinator_api import create_app


def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully."""
    print("\n\nShutting down Consumer Group Coordinator...")
    sys.exit(0)


def main():
    """Run the Consumer Group Coordinator."""
    print("=" * 60)
    print("STARTING CONSUMER GROUP COORDINATOR")
    print("=" * 60)

    # Register signal handler
    signal.signal(signal.SIGINT, signal_handler)

    # Create coordinator
    coordinator = ConsumerGroupCoordinator(CONSUMER_GROUP_CONFIG)

    # Create Flask app
    app = create_app(coordinator)

    # Start coordinator (heartbeat monitor, etc.)
    coordinator.start()

    print(f"\nCoordinator Information:")
    print(f"  - Host: {CONSUMER_GROUP_CONFIG.coordinator_host}")
    print(f"  - Port: {CONSUMER_GROUP_CONFIG.coordinator_port}")
    print(f"  - Session Timeout: {CONSUMER_GROUP_CONFIG.session_timeout_ms}ms")
    print(f"  - Heartbeat Interval: {CONSUMER_GROUP_CONFIG.heartbeat_interval_ms}ms")
    print(f"  - Assignment Strategy: {CONSUMER_GROUP_CONFIG.default_assignor}")

    print(f"\nSwagger Documentation:")
    print(f"  http://localhost:{CONSUMER_GROUP_CONFIG.coordinator_port}/swagger")

    print(f"\nAPI Endpoints:")
    print(f"  GET  /api/v1/groups                    - List all groups")
    print(f"  GET  /api/v1/groups/<group_id>         - Get group details")
    print(f"  POST /api/v1/groups/<group_id>/join    - Join a group")
    print(f"  POST /api/v1/groups/<group_id>/sync    - Sync to get assignment")
    print(f"  POST /api/v1/groups/<group_id>/heartbeat - Send heartbeat")
    print(f"  POST /api/v1/groups/<group_id>/leave   - Leave a group")

    print(f"\nExample: Join a consumer group")
    print(f'  curl -X POST http://localhost:{CONSUMER_GROUP_CONFIG.coordinator_port}/api/v1/groups/my-group/join \\')
    print(f'    -H "Content-Type: application/json" \\')
    print(f'    -d \'{{"consumer_id": "consumer-1", "topics": ["test-topic"]}}\'')

    print("\nPress Ctrl+C to stop")
    print("-" * 60)

    try:
        # Run Flask app
        app.run(
            host=CONSUMER_GROUP_CONFIG.coordinator_host,
            port=CONSUMER_GROUP_CONFIG.coordinator_port,
            debug=False,
            use_reloader=False
        )
    except KeyboardInterrupt:
        print("\n\nShutting down...")
    finally:
        coordinator.stop()
        print("Consumer Group Coordinator stopped")


if __name__ == "__main__":
    main()
