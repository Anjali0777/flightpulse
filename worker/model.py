"""Educational logistic model. Trained entirely on synthetic labels, not airline data."""
import math
import random


def sigmoid(z):
    return 1 / (1 + math.exp(-max(-40, min(40, z))))


def features(event):
    return [1.0, min(event['delay_minutes'], 120) / 60,
            min(event['inbound_delay_minutes'], 120) / 60,
            event['weather_severity'], (60 - min(event['turnaround_minutes'], 120)) / 60]


def train(seed=42, n=1600, epochs=120):
    rng = random.Random(seed)
    samples = []
    for _ in range(n):
        event = dict(delay_minutes=rng.randrange(121), inbound_delay_minutes=rng.randrange(121),
                     weather_severity=rng.random(), turnaround_minutes=rng.randrange(20, 121))
        x = features(event)
        # Synthetic target: likelihood of additional delay of >=15 minutes.
        probability = sigmoid(-3.8 + 0.8*x[1] + 1.25*x[2] + 2.4*x[3] + 1.4*x[4])
        samples.append((x, int(rng.random() < probability)))
    weights = [0.0] * 5
    for _ in range(epochs):
        gradient = [0.0] * 5
        for x, y in samples:
            error = sigmoid(sum(w*v for w, v in zip(weights, x))) - y
            for i, value in enumerate(x):
                gradient[i] += error * value
        weights = [w - 0.8*g/n for w, g in zip(weights, gradient)]
    return weights


def predict(event, weights):
    return round(sigmoid(sum(w*x for w, x in zip(weights, features(event)))), 4)


def alert_for(event, risk):
    if event['status'] == 'cancelled':
        return 'cancellation', 'Flight cancelled; review passenger rebooking and resource allocation.'
    if event['status'] == 'departed':
        return None
    if event['delay_minutes'] >= 30:
        return 'major_delay', f"Reported delay: {event['delay_minutes']} minutes. Review gate and crew impact."
    if risk >= 0.65:
        return 'delay_risk', 'Elevated synthetic delay risk; review inbound aircraft, weather and turnaround.'
    return None
