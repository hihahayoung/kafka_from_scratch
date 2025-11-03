"""Flask application factory for broker."""

import sys
import os
import threading
import time
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from flask import Flask
from src.broker.broker import Broker
from src.broker.api import create_app
from config.broker_config import BrokerConfig

def health_check_loop(broker: Broker, interval: int = 5):
    """Background thread to check broker health and elect new leaders.

    Args:
        broker: Broker instance
        interval: Check interval in seconds
    """
    time.sleep(10)  # Wait for cluster to stabilize
    while True:
        try:
            broker.check_and_elect_leaders()
        except Exception as e:
            print(f"Error in health check loop: {e}")
        time.sleep(interval)

def run_broker(broker_id: int):
    """Run a broker instance.

    Args:
        broker_id: Broker ID (0, 1, or 2)
    """
    # Create broker configuration
    config = BrokerConfig(broker_id)

    # Create broker instance
    broker = Broker(config)

    # Start health check thread
    health_thread = threading.Thread(target=health_check_loop, args=(broker,), daemon=True)
    health_thread.start()
    print(f"Started health check thread for broker {broker_id}")

    # Create Flask app
    app = create_app(broker)

    # Run the app
    print(f"Starting broker {broker_id} on port {config.port}")
    app.run(host='0.0.0.0', port=config.port, debug=False)

if __name__ == '__main__':
    # Get broker ID from command line
    if len(sys.argv) != 2:
        print("Usage: python app.py <broker_id>")
        sys.exit(1)

    try:
        broker_id = int(sys.argv[1])
        if broker_id not in [0, 1, 2]:
            raise ValueError("Broker ID must be 0, 1, or 2")
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)

    run_broker(broker_id)