"""Send reproducible fictional airline updates through the public API."""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from urllib.request import Request, urlopen


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--flights', type=int, default=5)
    parser.add_argument('--rounds', type=int, default=4)
    parser.add_argument('--interval', type=float, default=.5)
    parser.add_argument('--url', default='http://localhost:8080')
    args = parser.parse_args()
    rng = random.Random(42)
    prefix = uuid.uuid4().hex[:8].upper()
    routes = [('ORD','LGA'), ('DEN','SFO'), ('IAD','MCO'), ('ORD','SEA'), ('EWR','LAX')]
    for sequence in range(1, args.rounds+1):
        for i in range(args.flights):
            fid = f'FP-{prefix}-{i}'
            origin, destination = routes[i % len(routes)]
            delay = rng.randrange(0, 61)
            event = dict(event_id=f'{fid}-{sequence}', flight_id=fid, sequence=sequence, origin=origin,
                         destination=destination, gate=f'B{i+1}', status='delayed' if delay>=15 else 'scheduled',
                         delay_minutes=delay, inbound_delay_minutes=rng.randrange(0, 90),
                         weather_severity=round(rng.random(), 2), turnaround_minutes=rng.randrange(20, 80),
                         occurred_at=datetime.now(timezone.utc).isoformat())
            request = Request(args.url+'/events', data=json.dumps(event).encode(), headers={'Content-Type':'application/json'})
            with urlopen(request, timeout=12) as response:
                print(response.status, fid, sequence, event['status'])
        time.sleep(args.interval)


if __name__=='__main__':
    main()
