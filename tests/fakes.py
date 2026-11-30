"""Test doubles shared by several test files."""


class FakeProducer:
    """Stands in for the Kafka producer, so sending logic is tested without a broker."""

    def __init__(self, buffer_full_once=False, delivery_error=None, unsent=0):
        self.buffer_full_once = buffer_full_once
        self.delivery_error = delivery_error
        self.unsent = unsent
        self.sent = []

    def produce(self, topic, key, value, on_delivery):
        if self.buffer_full_once:
            self.buffer_full_once = False
            raise BufferError("local queue is full")
        self.sent.append((topic, key, value))
        on_delivery(self.delivery_error, None)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return self.unsent
