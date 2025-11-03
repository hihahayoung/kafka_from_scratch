"""Log segment implementation for append-only storage."""

import os
import json
import threading
from typing import List, Optional, Tuple
from src.core.message import Message
from src.utils.logger import storage_logger

class LogSegment:
    """Append-only log segment for storing messages."""

    def __init__(self, base_offset: int, file_path: str):
        """Initialize a log segment.

        Args:
            base_offset: Starting offset for this segment
            file_path: Path to the log file
        """
        self.base_offset = base_offset
        self.file_path = file_path
        self.index_path = file_path.replace('.log', '.index')
        self.lock = threading.RLock()
        self.current_offset = base_offset
        self.index = {}  # offset -> file_position mapping
        self.file = None
        self.size = 0

        self._ensure_files()
        self._load_index()

    def _ensure_files(self):
        """Ensure log and index files exist."""
        os.makedirs(os.path.dirname(self.file_path), exist_ok=True)

        # Open in append mode for writing, but allow reading
        if not os.path.exists(self.file_path):
            open(self.file_path, 'a').close()

        if not os.path.exists(self.index_path):
            with open(self.index_path, 'w') as f:
                json.dump({}, f)

    def _load_index(self):
        """Load index from file."""
        try:
            if os.path.exists(self.index_path):
                with open(self.index_path, 'r') as f:
                    content = f.read()
                    if content:
                        data = json.loads(content)
                        self.index = {int(k): v for k, v in data.items()}
                        if self.index:
                            self.current_offset = max(self.index.keys()) + 1
        except (json.JSONDecodeError, ValueError) as e:
            storage_logger.warning(f"Could not load index, starting fresh: {e}")
            self.index = {}

    def _save_index(self):
        """Save index to file."""
        with open(self.index_path, 'w') as f:
            json.dump(self.index, f)

    def append(self, message: Message) -> int:
        """Append a message to the log segment.

        Args:
            message: Message to append

        Returns:
            The offset of the appended message
        """
        with self.lock:
            # Set the offset
            message.offset = self.current_offset

            # Get current file position
            with open(self.file_path, 'a+b') as f:
                file_position = f.tell()

                # Write message
                log_line = message.to_log_format() + '\n'
                f.write(log_line.encode('utf-8'))

                # Update index
                self.index[self.current_offset] = file_position

                # Update size
                self.size = f.tell()

            # Save index periodically (every 10 messages)
            if self.current_offset % 10 == 0:
                self._save_index()

            offset = self.current_offset
            self.current_offset += 1

            storage_logger.debug(f"Appended message at offset {offset} to {self.file_path}")
            return offset

    def read(self, start_offset: int, max_messages: int = 100) -> List[Message]:
        """Read messages from the segment.

        Args:
            start_offset: Starting offset to read from
            max_messages: Maximum number of messages to read

        Returns:
            List of messages
        """
        messages = []

        with self.lock:
            if not self.index:
                return messages

            # Find starting position
            available_offsets = sorted([o for o in self.index.keys() if o >= start_offset])

            if not available_offsets:
                return messages

            with open(self.file_path, 'rb') as f:
                for offset in available_offsets[:max_messages]:
                    try:
                        f.seek(self.index[offset])
                        line = f.readline().decode('utf-8').strip()
                        if line:
                            message = Message.from_log_format(line)
                            messages.append(message)
                    except Exception as e:
                        storage_logger.error(f"Error reading message at offset {offset}: {e}")

        return messages

    def read_last(self, count: int = 1) -> List[Message]:
        """Read the last N messages from the segment.

        Args:
            count: Number of messages to read

        Returns:
            List of messages
        """
        with self.lock:
            if not self.index:
                return []

            offsets = sorted(self.index.keys())
            start_offset = offsets[-count] if len(offsets) >= count else offsets[0]
            return self.read(start_offset, count)

    def get_last_offset(self) -> Optional[int]:
        """Get the last offset in this segment."""
        with self.lock:
            if self.index:
                return max(self.index.keys())
            return None

    def get_size(self) -> int:
        """Get the size of the log file in bytes."""
        if os.path.exists(self.file_path):
            return os.path.getsize(self.file_path)
        return 0

    def close(self):
        """Close the segment and save index."""
        with self.lock:
            self._save_index()
            if self.file:
                self.file.close()
                self.file = None

    def delete(self):
        """Delete the segment files."""
        with self.lock:
            self.close()
            if os.path.exists(self.file_path):
                os.remove(self.file_path)
            if os.path.exists(self.index_path):
                os.remove(self.index_path)