#!/usr/bin/env python3
"""Script to run a 3-broker Kafka cluster."""

import subprocess
import sys
import time
import signal
import os

def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully."""
    print("\n\n🛑 Shutting down cluster...")
    sys.exit(0)

def main():
    """Run the Kafka cluster with 3 brokers."""
    print("="*60)
    print("🚀 STARTING KAFKA CLUSTER")
    print("="*60)

    # Register signal handler for clean shutdown
    signal.signal(signal.SIGINT, signal_handler)

    # Start brokers
    processes = []

    for broker_id in [0, 1, 2]:
        port = 5001 + broker_id
        print(f"\n📦 Starting Broker {broker_id} on port {port}...")

        # Start broker process without capturing output (so logs are visible)
        process = subprocess.Popen(
            [sys.executable, "src/broker/app.py", str(broker_id)],
            text=True
        )
        processes.append(process)
        time.sleep(2)  # Give broker time to start

    print("\n" + "="*60)
    print("✅ KAFKA CLUSTER IS RUNNING")
    print("="*60)

    print("\n📊 Cluster Information:")
    print("  • Broker 0: http://localhost:5001")
    print("  • Broker 1: http://localhost:5002")
    print("  • Broker 2: http://localhost:5003")

    print("\n📚 Swagger Documentation:")
    print("  • Broker 0: http://localhost:5001/swagger")
    print("  • Broker 1: http://localhost:5002/swagger")
    print("  • Broker 2: http://localhost:5003/swagger")

    print("\n🔧 Quick Start Commands:")
    print("\n1. Create a topic:")
    print('   curl -X POST http://localhost:5001/topics \\')
    print('     -H "Content-Type: application/json" \\')
    print('     -d \'{"name": "test-topic", "num_partitions": 1, "replication_factor": 3}\'')

    print("\n2. Check topic metadata:")
    print('   curl http://localhost:5001/topics/test-topic')

    print("\n3. Produce a message (to leader broker):")
    print('   curl -X POST http://localhost:5001/topics/test-topic/messages \\')
    print('     -H "Content-Type: application/json" \\')
    print('     -d \'{"value": "Hello Kafka!"}\'')

    print("\n4. Consume messages:")
    print('   curl http://localhost:5001/topics/test-topic/messages?offset=0')

    print("\n5. Check broker health:")
    print('   curl http://localhost:5001/health')

    print("\n⚡ Press Ctrl+C to stop the cluster")
    print("-"*60)

    try:
        # Keep the main process running
        while True:
            # Check if all processes are still running
            for i, process in enumerate(processes):
                if process.poll() is not None:
                    print(f"\n⚠️  Broker {i} has stopped (exit code: {process.returncode})")
                    # Optionally restart the broker
                    # print(f"🔄 Restarting Broker {i}...")
                    # process = subprocess.Popen(
                    #     [sys.executable, "src/broker/app.py", str(i)],
                    #     text=True
                    # )
                    # processes[i] = process

            time.sleep(5)

    except KeyboardInterrupt:
        print("\n\n🛑 Shutting down cluster...")
        for i, process in enumerate(processes):
            print(f"   Stopping Broker {i}...")
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        print("\n✅ Cluster stopped successfully")

if __name__ == "__main__":
    main()