import time


class CommunicationMetrics:
    """Communication-level metrics for complete three-sensor MQTT packets."""

    def __init__(self) -> None:
        self._sequence_ids: set[int] = set()
        self._min_sequence: int | None = None
        self._max_sequence: int | None = None
        self._offset_ms: float | None = None
        self._last_timestamp_ms: int | None = None

    def packet_loss_percent(self, sequence_id: int, timestamp_ms: int) -> float:
        # A lower sequence ID or timestamp indicates an ESP32 reboot/counter reset.
        if (
            self._max_sequence is not None
            and (sequence_id < self._max_sequence or (self._last_timestamp_ms is not None and timestamp_ms < self._last_timestamp_ms))
        ):
            self._sequence_ids.clear()
            self._min_sequence = None
            self._max_sequence = None

        self._sequence_ids.add(sequence_id)  # duplicates count once
        self._min_sequence = sequence_id if self._min_sequence is None else min(self._min_sequence, sequence_id)
        self._max_sequence = sequence_id if self._max_sequence is None else max(self._max_sequence, sequence_id)
        self._last_timestamp_ms = timestamp_ms

        expected = self._max_sequence - self._min_sequence + 1
        if expected <= 0:
            return 0.0
        received = len(self._sequence_ids)
        return max(0.0, (1 - received / expected) * 100)

    def relative_latency_ms(self, timestamp_ms: int) -> float:
        # ESP32 millis() and the server clock have different origins. The first
        # received packet establishes a relative offset; this is not absolute
        # one-way network latency.
        received_at_ms = time.monotonic() * 1000
        if self._offset_ms is None:
            self._offset_ms = received_at_ms - timestamp_ms
        return max(0.0, received_at_ms - (timestamp_ms + self._offset_ms))


metrics = CommunicationMetrics()
