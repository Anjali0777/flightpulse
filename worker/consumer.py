"""Kafka consumer: persist first, then commit offsets. One worker per partition at a time."""
import json
import logging
import os
import re
import signal
import time
from datetime import datetime

import psycopg
import redis
from confluent_kafka import Consumer, KafkaException
from psycopg.rows import dict_row

from model import train, predict, alert_for

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('flightpulse')
running = True


def stop(*_):
    global running
    running = False


def validate(event):
    if not isinstance(event, dict):
        raise ValueError('expected object')
    for k in ('event_id', 'flight_id'):
        if not re.fullmatch(r'[A-Z0-9][A-Z0-9_-]{0,63}', event[k]):
            raise ValueError('invalid id')
    for k in ('origin', 'destination'):
        if not re.fullmatch(r'[A-Z]{3}', event[k]):
            raise ValueError('invalid airport')
    if event['origin'] == event['destination'] or type(event['sequence']) is not int or not 0 < event['sequence'] <= 2**63-1:
        raise ValueError('invalid route or sequence')
    if event['status'] not in ('scheduled', 'boarding', 'delayed', 'departed', 'cancelled'):
        raise ValueError('invalid status')
    if not isinstance(event['gate'], str) or len(event['gate'].encode()) > 16:
        raise ValueError('invalid gate')
    for k in ('delay_minutes', 'inbound_delay_minutes', 'turnaround_minutes'):
        if type(event[k]) is not int or not 0 <= event[k] <= 1440:
            raise ValueError('invalid minutes')
    if type(event['weather_severity']) not in (float, int) or not 0 <= event['weather_severity'] <= 1:
        raise ValueError('invalid weather severity')
    if datetime.fromisoformat(event['occurred_at'].replace('Z', '+00:00')).tzinfo is None:
        raise ValueError('timestamp must have timezone')
    return event


UPSERT = '''INSERT INTO flights (flight_id, sequence, origin, destination, gate, status, delay_minutes,
 inbound_delay_minutes, weather_severity, turnaround_minutes, occurred_at, delay_risk)
 VALUES (%(flight_id)s, %(sequence)s, %(origin)s, %(destination)s, %(gate)s, %(status)s, %(delay_minutes)s,
 %(inbound_delay_minutes)s, %(weather_severity)s, %(turnaround_minutes)s, %(occurred_at)s, %(delay_risk)s)
 ON CONFLICT (flight_id) DO UPDATE SET sequence=EXCLUDED.sequence, origin=EXCLUDED.origin,
 destination=EXCLUDED.destination, gate=EXCLUDED.gate, status=EXCLUDED.status,
 delay_minutes=EXCLUDED.delay_minutes, inbound_delay_minutes=EXCLUDED.inbound_delay_minutes,
 weather_severity=EXCLUDED.weather_severity, turnaround_minutes=EXCLUDED.turnaround_minutes,
 occurred_at=EXCLUDED.occurred_at, delay_risk=EXCLUDED.delay_risk, updated_at=now()
 WHERE flights.sequence < EXCLUDED.sequence RETURNING flight_id'''


def process(conn, cache, event, weights):
    risk = predict(event, weights)
    with conn.transaction():
        inserted = conn.execute('INSERT INTO processed_events(event_id, flight_id, sequence) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING RETURNING event_id',
                                (event['event_id'], event['flight_id'], event['sequence'])).fetchone()
        if inserted:
            updated = conn.execute(UPSERT, {**event, 'delay_risk': risk}).fetchone()
            alert = alert_for(event, risk)
            if updated and alert:
                conn.execute('INSERT INTO alerts(event_id,flight_id,kind,message,risk) VALUES (%s,%s,%s,%s,%s)',
                             (event['event_id'],event['flight_id'],*alert,risk))
        snapshot = conn.execute('SELECT * FROM flights WHERE flight_id=%s', (event['flight_id'],)).fetchone()
    # Do not roll back durable data because an optional cache is unavailable.
    # Lua prevents a delayed write replacing a higher-sequence cached snapshot.
    if snapshot:
        try:
            cache.eval('''local old=redis.call('GET',KEYS[1]); if not old or tonumber(cjson.decode(old).sequence) <= tonumber(ARGV[1]) then redis.call('SET',KEYS[1],ARGV[2],'EX',30); return 1 end; return 0''',
                       1, 'flight:' + event['flight_id'], str(snapshot['sequence']), json.dumps(snapshot, default=str))
        except redis.RedisError:
            log.warning('Redis unavailable; API can fall back to PostgreSQL')


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    weights = train()
    cache = redis.Redis(host=os.getenv('REDIS_HOST','localhost'), port=int(os.getenv('REDIS_PORT','6379')), socket_timeout=2)
    consumer = Consumer({'bootstrap.servers': os.getenv('KAFKA_BROKERS','localhost:9092'), 'group.id':'flightpulse-processor-v1', 'auto.offset.reset':'earliest', 'enable.auto.commit':False})
    consumer.subscribe([os.getenv('KAFKA_TOPIC','flight-events')])
    conn = None
    try:
        while running:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            try:
                event = validate(json.loads(msg.value()))
                if msg.key() != event['flight_id'].encode():
                    raise ValueError('partition key must match flight_id')
            except (ValueError, TypeError, KeyError, AttributeError) as exc:
                log.warning('Discarding invalid event at partition %s offset %s: %s', msg.partition(), msg.offset(), exc)
                consumer.commit(message=msg, asynchronous=False)
                continue
            # Retry boundedly; exit on repeated failure without committing the offset.
            for attempt in range(5):
                try:
                    if conn is None or conn.closed:
                        conn = psycopg.connect(os.environ['DATABASE_URL'], autocommit=True, row_factory=dict_row, connect_timeout=5)
                    process(conn, cache, event, weights)
                    consumer.commit(message=msg, asynchronous=False)
                    log.info('Processed %s for %s', event['event_id'], event['flight_id'])
                    break
                except (psycopg.Error, KafkaException):
                    log.exception('Processing failed, attempt %s', attempt+1)
                    if conn is not None:
                        conn.close()
                    conn = None
                    if attempt == 4:
                        raise
                    time.sleep(2**attempt)
    finally:
        consumer.close()
        if conn is not None:
            conn.close()


if __name__ == '__main__':
    main()
