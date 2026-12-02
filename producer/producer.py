"""Read Wikimedia's server-sent event stream and publish each event to Kafka.

Delivery is at-least-once: after a crash some events are sent again.
The silver layer removes those repeats.
"""
import argparse
import json
import logging
import os
import time
from pathlib import Path

TOPIC = "wiki.recentchange"
URL = "https://stream.wikimedia.org/v2/stream/recentchange"
SAVE_EVERY_SECONDS = 5
log = logging.getLogger("producer")


def parse_sse(lines):
    """Yield (event_id, data) for each server-sent event."""
    event_id, data = None, []
    for line in lines:
        if line == "":
            if data:
                yield event_id, "\n".join(data)
            event_id, data = None, []
            continue
        field, _, value = line.partition(":")
        value = value[1:] if value.startswith(" ") else value
        if field == "id":
            event_id = value
        elif field == "data":
            data.append(value)


def prepare(data: str):
    """Return (key, value), or None for Wikimedia's artificial 'canary' events.

    Bad input is still sent, so Spark can quarantine it and nothing is hidden.
    """
    try:
        event = json.loads(data)
        if (event.get("meta") or {}).get("domain") == "canary":
            return None
        # Same page -> same partition -> order is kept for that page.
        key = f"{event.get('wiki')}:{event.get('title')}"
    except (ValueError, AttributeError):
        key = None
    return key, data


class Publisher:
    def __init__(self, bootstrap):
        from confluent_kafka import Producer

        self.failed = 0
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "linger.ms": 100,
            "compression.type": "lz4",
        })

    def _report(self, err, _msg):
        if err:
            self.failed += 1
            log.error("delivery failed: %s", err)

    def send(self, key, value):
        while True:
            try:
                self.producer.produce(TOPIC, key=key, value=value, on_delivery=self._report)
                break
            except BufferError:  # local queue is full: wait for Kafka to catch up
                self.producer.poll(1)
        self.producer.poll(0)

    def confirm(self):
        """True only if everything sent so far reached Kafka."""
        return self.producer.flush(30) == 0 and self.failed == 0


def save_state(path: Path, event_id: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(event_id)
    tmp.replace(path)


def stream(publisher, state: Path, user_agent: str):
    import requests

    headers = {"User-Agent": user_agent, "Accept": "text/event-stream"}
    if state.exists():
        headers["Last-Event-ID"] = state.read_text()  # resume where we stopped
    with requests.get(URL, headers=headers, stream=True, timeout=(10, 60)) as response:
        response.raise_for_status()
        response.encoding = "utf-8"
        sent, last_id, saved_at = 0, None, time.monotonic()
        for event_id, data in parse_sse(response.iter_lines(chunk_size=1024, decode_unicode=True)):
            message = prepare(data)
            if message:
                publisher.send(*message)
                sent += 1
            last_id = event_id or last_id
            if time.monotonic() - saved_at >= SAVE_EVERY_SECONDS:
                if not publisher.confirm():
                    raise RuntimeError("Kafka did not confirm delivery")
                if last_id:
                    save_state(state, last_id)
                log.info("published %d events on this connection", sent)
                saved_at = time.monotonic()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", help="replay a file with one event per line (offline demo)")
    args = parser.parse_args()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

    if args.file:
        publisher = Publisher(bootstrap)
        for line in Path(args.file).read_text(encoding="utf-8").splitlines():
            message = prepare(line)
            if message:
                publisher.send(*message)
        if not publisher.confirm():
            raise SystemExit("some messages were not delivered")
        log.info("replay finished")
        return

    state = Path(os.getenv("STATE_FILE", ".state/last_event_id"))
    user_agent = os.environ["WIKI_USER_AGENT"]
    delay = 1
    while True:
        started = time.monotonic()
        try:
            # A new Publisher drops failed state; we resend from the saved id.
            stream(Publisher(bootstrap), state, user_agent)
        except Exception as exc:
            log.warning("stream interrupted: %s", exc)
        delay = 1 if time.monotonic() - started > 60 else min(delay * 2, 60)
        time.sleep(delay)


if __name__ == "__main__":
    main()
