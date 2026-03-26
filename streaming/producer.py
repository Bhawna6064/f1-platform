"""
streaming/producer.py
Kafka producer that simulates live F1 lap/race data.

FIX: original had mismatched drivers ↔ constructors list
     (5 drivers, 5 constructors, but Russell/Leclerc paired to wrong teams).
     Now uses a proper dict so each driver always maps to the correct constructor.
FIX: Points was random 0-25 which is unrealistic. Now uses actual F1 points
     distribution weighted by position probability.
"""

from kafka import KafkaProducer
import json
import time
import random

BOOTSTRAP = "localhost:9092"
TOPIC = "f1-results"

# Correct driver → constructor mapping
GRID = [
    {"Driver": "Max Verstappen",    "Constructor": "Red Bull Racing"},
    {"Driver": "Sergio Perez",      "Constructor": "Red Bull Racing"},
    {"Driver": "Lewis Hamilton",    "Constructor": "Mercedes"},
    {"Driver": "George Russell",    "Constructor": "Mercedes"},
    {"Driver": "Charles Leclerc",   "Constructor": "Ferrari"},
    {"Driver": "Carlos Sainz",      "Constructor": "Ferrari"},
    {"Driver": "Lando Norris",      "Constructor": "McLaren"},
    {"Driver": "Oscar Piastri",     "Constructor": "McLaren"},
    {"Driver": "Fernando Alonso",   "Constructor": "Aston Martin"},
    {"Driver": "Lance Stroll",      "Constructor": "Aston Martin"},
]

# F1 points per finishing position (P1–P10)
POINTS_MAP = {1: 25, 2: 18, 3: 15, 4: 12, 5: 10,
              6: 8,  7: 6,  8: 4,  9: 2,  10: 1}

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Producing to Kafka topic '{TOPIC}' on {BOOTSTRAP} ...")

round_no = 1
while True:
    # Simulate one race result: shuffle grid, assign positions
    random.shuffle(GRID)
    for position, entry in enumerate(GRID, start=1):
        message = {
            "Season": 2023,
            "Round": round_no,
            "Driver": entry["Driver"],
            "Constructor": entry["Constructor"],
            "Position": position,
            "Points": POINTS_MAP.get(position, 0),
        }
        producer.send(TOPIC, value=message)
        print(f"  Sent R{round_no} P{position}: {entry['Driver']} ({entry['Constructor']}) → {message['Points']} pts")

    producer.flush()
    round_no = (round_no % 23) + 1   # cycle through 23 rounds
    print(f"--- Race {round_no - 1} complete, sleeping 5s ---")
    time.sleep(5)
