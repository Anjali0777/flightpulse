import unittest
from model import train, predict, alert_for


class ModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.weights = train()

    def test_higher_disruption_risk(self):
        low = dict(delay_minutes=0, inbound_delay_minutes=0, weather_severity=0, turnaround_minutes=100)
        high = dict(delay_minutes=40, inbound_delay_minutes=90, weather_severity=1, turnaround_minutes=20)
        a, b = predict(low, self.weights), predict(high, self.weights)
        self.assertTrue(0 <= a < b <= 1)

    def test_alert_precedence(self):
        self.assertEqual(alert_for(dict(status='cancelled', delay_minutes=60), .9)[0], 'cancellation')
        self.assertEqual(alert_for(dict(status='delayed', delay_minutes=30), .1)[0], 'major_delay')
        self.assertEqual(alert_for(dict(status='scheduled', delay_minutes=0), .9)[0], 'delay_risk')
        self.assertIsNone(alert_for(dict(status='departed', delay_minutes=90), .99))
        self.assertIsNone(alert_for(dict(status='scheduled', delay_minutes=0), .1))

    def test_repeatable_training(self):
        self.assertEqual(self.weights, train())


if __name__ == '__main__':
    unittest.main()
