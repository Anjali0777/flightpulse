"""End-to-end contract check; requires docker compose up -d --build."""
import json
import os
import time
import uuid
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

BASE = os.getenv('FLIGHTPULSE_URL', 'http://localhost:8080')


def call(path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    with urlopen(Request(BASE+path, data=data, headers={'Content-Type':'application/json'}), timeout=10) as response:
        return response.status, json.load(response)


def wait_for(path, predicate, timeout=90):
    deadline = time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            status, data = call(path)
            if predicate(status, data):
                return data
        except (HTTPError, URLError, TimeoutError):
            pass
        time.sleep(1)
    raise AssertionError(f'timed out waiting for {path}')


def main():
    wait_for('/readyz', lambda status, _: status == 200)
    fid = 'FP-' + uuid.uuid4().hex[:12].upper()
    event = dict(event_id=fid+'-2', flight_id=fid, sequence=2, origin='ORD', destination='LGA', gate='B12',
                 status='delayed', delay_minutes=45, inbound_delay_minutes=60, weather_severity=.7,
                 turnaround_minutes=35, occurred_at=datetime.now(timezone.utc).isoformat())
    assert call('/events', event)[0] == 202
    assert call('/events', event)[0] == 202  # replay same ID
    stale = {**event, 'event_id':fid+'-1', 'sequence':1, 'delay_minutes':0, 'status':'scheduled'}
    assert call('/events', stale)[0] == 202
    # A later marker establishes that the stale event and replay were consumed first (same key/partition).
    marker = {**event, 'event_id':fid+'-3', 'sequence':3, 'status':'boarding', 'delay_minutes':10}
    assert call('/events', marker)[0] == 202
    snapshot = wait_for('/flights/'+fid, lambda _, data: data['sequence']==3)
    assert snapshot['status']=='boarding' and 0<=snapshot['delay_risk']<=1
    alerts = wait_for('/alerts', lambda _, data: any(a['event_id']==event['event_id'] for a in data))
    assert sum(a['event_id']==event['event_id'] for a in alerts)==1
    assert not any(a['event_id']==stale['event_id'] for a in alerts)
    print('Smoke test passed:', fid)


if __name__=='__main__':
    main()
