"""Test error scenarios and recovery through API endpoints."""

import requests
import time
import subprocess
import sys
import os
import signal
import json
from typing import Dict, Any, List, Optional

class KafkaErrorTester:
    """Test error scenarios and recovery in the Kafka cluster."""

    def __init__(self):
        self.base_urls = [
            "http://localhost:5001",  # Broker 0
            "http://localhost:5002",  # Broker 1
            "http://localhost:5003"   # Broker 2
        ]
        self.test_topic = "error-test-topic"
        self.processes: Dict[int, subprocess.Popen] = {}

    def start_broker(self, broker_id: int) -> subprocess.Popen:
        """Start a single broker."""
        print(f"\n🚀 Starting broker {broker_id}...")
        process = subprocess.Popen(
            [sys.executable, "src/broker/app.py", str(broker_id)],
            text=True
        )
        self.processes[broker_id] = process
        time.sleep(2)  # Wait for broker to start
        return process

    def stop_broker(self, broker_id: int):
        """Stop a single broker."""
        print(f"\n🛑 Stopping broker {broker_id}...")
        if broker_id in self.processes:
            process = self.processes[broker_id]
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            del self.processes[broker_id]
            print(f"✅ Broker {broker_id} stopped")

    def is_broker_alive(self, broker_id: int) -> bool:
        """Check if a broker is responding."""
        try:
            response = requests.get(f"{self.base_urls[broker_id]}/health", timeout=1)
            return response.status_code == 200
        except:
            return False

    def create_topic(self, broker_id: int = 0) -> Optional[Dict[str, Any]]:
        """Create a test topic on specified broker."""
        try:
            response = requests.post(
                f"{self.base_urls[broker_id]}/topics",
                json={
                    "name": self.test_topic,
                    "num_partitions": 1,
                    "replication_factor": 3
                }
            )
            if response.status_code == 200:
                print(f"✅ Topic '{self.test_topic}' created on broker {broker_id}")
                return response.json()
            else:
                print(f"❌ Failed to create topic: {response.text}")
                return None
        except Exception as e:
            print(f"❌ Error creating topic: {e}")
            return None

    def produce_message(self, broker_id: int, value: str) -> Optional[Dict[str, Any]]:
        """Produce a message to the test topic."""
        try:
            response = requests.post(
                f"{self.base_urls[broker_id]}/topics/{self.test_topic}/messages",
                json={"value": value}
            )
            if response.status_code == 200:
                result = response.json()
                print(f"✅ Message produced to broker {broker_id}: offset={result['offset']}")
                return result
            else:
                print(f"❌ Failed to produce message: {response.text}")
                return None
        except Exception as e:
            print(f"❌ Error producing message to broker {broker_id}: {e}")
            return None

    def consume_messages(self, broker_id: int, offset: int = 0) -> Optional[List[Dict]]:
        """Consume messages from the test topic."""
        try:
            response = requests.get(
                f"{self.base_urls[broker_id]}/topics/{self.test_topic}/messages",
                params={"offset": offset, "max_messages": 10}
            )
            if response.status_code == 200:
                result = response.json()
                messages = result.get('messages', [])
                print(f"✅ Consumed {len(messages)} messages from broker {broker_id}")
                return messages
            else:
                print(f"❌ Failed to consume messages: {response.text}")
                return None
        except Exception as e:
            print(f"❌ Error consuming from broker {broker_id}: {e}")
            return None

    def get_topic_metadata(self, broker_id: int) -> Optional[Dict[str, Any]]:
        """Get topic metadata from a broker."""
        try:
            response = requests.get(
                f"{self.base_urls[broker_id]}/topics/{self.test_topic}"
            )
            if response.status_code == 200:
                return response.json()
            return None
        except:
            return None

    def test_1_broker_failure_during_production(self):
        """Test: Kill leader broker while producing messages."""
        print("\n" + "="*60)
        print("TEST 1: Broker Failure During Message Production")
        print("="*60)

        # Start all brokers
        for i in range(3):
            self.start_broker(i)

        # Create topic
        topic_metadata = self.create_topic(0)
        if not topic_metadata:
            print("❌ Failed to create topic")
            return

        # Find leader broker for partition 0
        partition_info = topic_metadata['partitions']['0']
        leader_broker = partition_info['leader']
        print(f"\n📊 Partition 0 leader: Broker {leader_broker}")
        print(f"📊 Replicas: {partition_info['replicas']}")

        # Produce some messages to leader
        print(f"\n📝 Producing messages to leader (broker {leader_broker})...")
        for i in range(5):
            self.produce_message(leader_broker, f"message-{i}")
            time.sleep(0.5)

        # Kill the leader broker
        print(f"\n💥 Simulating leader failure - killing broker {leader_broker}")
        self.stop_broker(leader_broker)
        time.sleep(2)

        # Try to produce to other brokers
        other_brokers = [b for b in range(3) if b != leader_broker]
        print(f"\n📝 Attempting to produce to remaining brokers {other_brokers}...")

        for broker_id in other_brokers:
            if self.is_broker_alive(broker_id):
                result = self.produce_message(broker_id, f"after-failure-{broker_id}")
                if result:
                    print(f"✅ Successfully produced to broker {broker_id}")
                    break

        # Try to consume from remaining brokers
        print("\n📖 Attempting to consume from remaining brokers...")
        for broker_id in other_brokers:
            if self.is_broker_alive(broker_id):
                messages = self.consume_messages(broker_id)
                if messages:
                    print(f"✅ Successfully consumed {len(messages)} messages from broker {broker_id}")
                    for msg in messages:
                        print(f"   - Offset {msg['offset']}: {msg['value']}")

        # Restart the failed broker
        print(f"\n🔄 Restarting failed broker {leader_broker}")
        self.start_broker(leader_broker)
        time.sleep(3)

        # Check if data is recovered
        print(f"\n🔍 Checking data recovery on restarted broker {leader_broker}...")
        messages = self.consume_messages(leader_broker)
        if messages:
            print(f"✅ Broker {leader_broker} recovered with {len(messages)} messages")

        # Cleanup
        for broker_id in range(3):
            self.stop_broker(broker_id)

    def test_2_multiple_broker_failures(self):
        """Test: Kill multiple brokers and test minimum ISR."""
        print("\n" + "="*60)
        print("TEST 2: Multiple Broker Failures (Testing ISR)")
        print("="*60)

        # Start all brokers
        for i in range(3):
            self.start_broker(i)

        # Create topic
        topic_metadata = self.create_topic(0)
        if not topic_metadata:
            print("❌ Failed to create topic")
            return

        # Produce messages
        print("\n📝 Producing initial messages...")
        for i in range(5):
            self.produce_message(0, f"initial-{i}")

        # Kill broker 1
        print("\n💥 Killing broker 1...")
        self.stop_broker(1)
        time.sleep(2)

        # Try to produce (should still work with 2 brokers)
        print("\n📝 Producing with 2 brokers alive...")
        result = self.produce_message(0, "with-2-brokers")
        if result:
            print("✅ Production successful with 2 brokers")

        # Kill broker 2
        print("\n💥 Killing broker 2...")
        self.stop_broker(2)
        time.sleep(2)

        # Try to produce (only 1 broker - below min ISR)
        print("\n📝 Attempting to produce with only 1 broker (below min ISR)...")
        result = self.produce_message(0, "with-1-broker")
        if result:
            print("⚠️  Production succeeded even below min ISR (current implementation)")
        else:
            print("✅ Production blocked due to insufficient ISR")

        # Restart brokers
        print("\n🔄 Restarting all brokers...")
        self.start_broker(1)
        self.start_broker(2)
        time.sleep(3)

        # Verify data consistency across brokers
        print("\n🔍 Verifying data consistency across all brokers...")
        for broker_id in range(3):
            if self.is_broker_alive(broker_id):
                messages = self.consume_messages(broker_id)
                if messages:
                    print(f"Broker {broker_id}: {len(messages)} messages")

        # Cleanup
        for broker_id in range(3):
            self.stop_broker(broker_id)

    def test_3_network_partition_simulation(self):
        """Test: Simulate network partition by producing to different brokers."""
        print("\n" + "="*60)
        print("TEST 3: Network Partition Simulation")
        print("="*60)

        # Start all brokers
        for i in range(3):
            self.start_broker(i)

        # Create topic
        self.create_topic(0)

        print("\n📝 Producing messages to broker 0 (simulating partition)...")
        for i in range(3):
            self.produce_message(0, f"broker0-msg-{i}")

        # Kill broker 0 to simulate network partition
        print("\n💥 Simulating network partition - isolating broker 0")
        self.stop_broker(0)

        print("\n📝 Producing messages to broker 1 (during partition)...")
        for i in range(3):
            self.produce_message(1, f"broker1-msg-{i}")

        # Restart broker 0
        print("\n🔄 Healing network partition - restarting broker 0")
        self.start_broker(0)
        time.sleep(3)

        # Check data on all brokers
        print("\n🔍 Checking data after partition healing...")
        for broker_id in range(3):
            if self.is_broker_alive(broker_id):
                messages = self.consume_messages(broker_id)
                if messages:
                    print(f"Broker {broker_id}: {len(messages)} messages")
                    for msg in messages[-3:]:  # Show last 3 messages
                        print(f"   - {msg['value']}")

        # Cleanup
        for broker_id in range(3):
            self.stop_broker(broker_id)

    def test_4_rapid_broker_restarts(self):
        """Test: Rapidly restart brokers to test recovery speed."""
        print("\n" + "="*60)
        print("TEST 4: Rapid Broker Restarts")
        print("="*60)

        # Start all brokers
        for i in range(3):
            self.start_broker(i)

        # Create topic and produce messages
        self.create_topic(0)

        print("\n📝 Producing messages while rapidly restarting brokers...")

        # Produce messages while restarting brokers
        for cycle in range(3):
            broker_to_restart = cycle % 3

            # Produce a message
            self.produce_message((broker_to_restart + 1) % 3, f"cycle-{cycle}-before")

            # Restart a broker
            print(f"\n🔄 Rapid restart cycle {cycle}: restarting broker {broker_to_restart}")
            self.stop_broker(broker_to_restart)
            time.sleep(1)
            self.start_broker(broker_to_restart)
            time.sleep(2)

            # Produce another message
            self.produce_message(broker_to_restart, f"cycle-{cycle}-after")

        # Final check
        print("\n🔍 Final data verification...")
        for broker_id in range(3):
            if self.is_broker_alive(broker_id):
                messages = self.consume_messages(broker_id)
                if messages:
                    print(f"Broker {broker_id}: {len(messages)} messages recovered")

        # Cleanup
        for broker_id in range(3):
            self.stop_broker(broker_id)

    def test_5_invalid_operations(self):
        """Test: Try various invalid operations through API."""
        print("\n" + "="*60)
        print("TEST 5: Invalid Operations and Error Handling")
        print("="*60)

        # Start all brokers
        for i in range(3):
            self.start_broker(i)

        # Test 1: Produce to non-existent topic
        print("\n❌ Test: Produce to non-existent topic")
        try:
            response = requests.post(
                f"{self.base_urls[0]}/topics/non-existent-topic/messages",
                json={"value": "test"}
            )
            print(f"Response: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"Error: {e}")

        # Test 2: Create topic with invalid parameters
        print("\n❌ Test: Create topic with invalid replication factor")
        try:
            response = requests.post(
                f"{self.base_urls[0]}/topics",
                json={
                    "name": "invalid-topic",
                    "num_partitions": 1,
                    "replication_factor": 5  # More than available brokers
                }
            )
            print(f"Response: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"Error: {e}")

        # Test 3: Consume with invalid offset
        print("\n❌ Test: Consume with negative offset")
        self.create_topic(0)
        try:
            response = requests.get(
                f"{self.base_urls[0]}/topics/{self.test_topic}/messages",
                params={"offset": -1}
            )
            print(f"Response: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"Error: {e}")

        # Test 4: Produce without value
        print("\n❌ Test: Produce message without value")
        try:
            response = requests.post(
                f"{self.base_urls[0]}/topics/{self.test_topic}/messages",
                json={}
            )
            print(f"Response: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"Error: {e}")

        # Test 5: Access API on dead broker
        print("\n❌ Test: Access API on dead broker")
        self.stop_broker(2)
        time.sleep(1)
        try:
            response = requests.get(
                f"{self.base_urls[2]}/topics",
                timeout=2
            )
            print(f"Response: {response.status_code}")
        except requests.exceptions.RequestException as e:
            print(f"✅ Expected error: Cannot connect to dead broker - {type(e).__name__}")

        # Cleanup
        for broker_id in [0, 1]:
            self.stop_broker(broker_id)

    def cleanup_all(self):
        """Stop all running brokers."""
        print("\n🧹 Cleaning up all brokers...")
        for broker_id in list(self.processes.keys()):
            self.stop_broker(broker_id)

    def run_all_tests(self):
        """Run all error recovery tests."""
        tests = [
            self.test_1_broker_failure_during_production,
            self.test_2_multiple_broker_failures,
            self.test_3_network_partition_simulation,
            self.test_4_rapid_broker_restarts,
            self.test_5_invalid_operations
        ]

        for i, test in enumerate(tests, 1):
            try:
                test()
                print(f"\n✅ Test {i} completed")
            except Exception as e:
                print(f"\n❌ Test {i} failed: {e}")
            finally:
                # Ensure cleanup between tests
                self.cleanup_all()
                time.sleep(2)

        print("\n" + "="*60)
        print("All tests completed!")
        print("="*60)


def main():
    """Main function to run error recovery tests."""
    tester = KafkaErrorTester()

    print("🚀 Kafka Error Recovery Test Suite")
    print("This will test various error scenarios and recovery mechanisms")
    print("-" * 60)

    try:
        tester.run_all_tests()
    except KeyboardInterrupt:
        print("\n\n⚠️  Tests interrupted by user")
    finally:
        tester.cleanup_all()
        print("\n✅ All brokers stopped")


if __name__ == "__main__":
    main()