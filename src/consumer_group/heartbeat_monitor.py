"""Heartbeat monitor for consumer group members."""

import threading
import time
from typing import Callable, Optional
from src.utils.logger import broker_logger


class HeartbeatMonitor:
    """Monitors consumer heartbeats and triggers rebalance on failures."""

    def __init__(self, session_timeout_ms: int, check_interval_s: float = 10.0):
        """Initialize heartbeat monitor.

        Args:
            session_timeout_ms: Session timeout in milliseconds
            check_interval_s: How often to check heartbeats (seconds)
        """
        self.session_timeout_ms = session_timeout_ms
        self.check_interval_s = check_interval_s
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._on_member_expired: Optional[Callable[[str, str], None]] = None

    def set_expiration_callback(self, callback: Callable[[str, str], None]):
        """Set callback for when a member expires.

        Args:
            callback: Function(group_id, member_id) called when member expires
        """
        self._on_member_expired = callback

    def start(self, group_manager):
        """Start the heartbeat monitor.

        Args:
            group_manager: GroupManager instance to monitor
        """
        if self._thread and self._thread.is_alive():
            return

        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._monitor_loop,
            args=(group_manager,),
            daemon=True
        )
        self._thread.start()
        broker_logger.info("Heartbeat monitor started")

    def stop(self):
        """Stop the heartbeat monitor."""
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=5)
        broker_logger.info("Heartbeat monitor stopped")

    def _monitor_loop(self, group_manager):
        """Main monitoring loop.

        Args:
            group_manager: GroupManager instance
        """
        while not self._stop_event.is_set():
            try:
                self._check_heartbeats(group_manager)
            except Exception as e:
                broker_logger.error(f"Error in heartbeat monitor: {e}")

            # Wait for next check
            self._stop_event.wait(self.check_interval_s)

    def _check_heartbeats(self, group_manager):
        """Check all members for expired heartbeats.

        Args:
            group_manager: GroupManager instance
        """
        current_time = time.time()

        for group in group_manager.get_all_groups():
            expired_members = []

            for member_id, member in group.members.items():
                elapsed_ms = (current_time - member.last_heartbeat) * 1000
                if elapsed_ms > self.session_timeout_ms:
                    expired_members.append(member_id)
                    broker_logger.warning(
                        f"Member {member_id} in group {group.group_id} "
                        f"expired (no heartbeat for {elapsed_ms:.0f}ms)"
                    )

            # Remove expired members
            for member_id in expired_members:
                group_manager.remove_member(group.group_id, member_id)

                # Trigger callback if set
                if self._on_member_expired:
                    try:
                        self._on_member_expired(group.group_id, member_id)
                    except Exception as e:
                        broker_logger.error(
                            f"Error in expiration callback: {e}"
                        )

    def is_running(self) -> bool:
        """Check if monitor is running.

        Returns:
            True if running
        """
        return self._thread is not None and self._thread.is_alive()