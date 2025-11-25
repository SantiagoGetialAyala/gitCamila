import os
import time
import random
import json
import requests

def main():
    url = os.getenv("API_URL", "http://voting_api:5000/vote")
    sleep_ms = int(os.getenv("SLEEP_MS", "300"))
    users = [f"u{str(i).zfill(3)}" for i in range(1, 11)]
    regions = ["north","south","east","west"]
    candidates = ["candidateA","candidateB","candidateC"]
    while True:
        payload = {
            "user_id": random.choice(users),
            "candidate": random.choice(candidates),
            "region": random.choice(regions),
            "ip": f"10.0.0.{random.randint(1,250)}"
        }
        try:
            requests.post(url, headers={"Content-Type":"application/json"}, data=json.dumps(payload), timeout=3)
        except Exception:
            time.sleep(1)
        time.sleep(sleep_ms/1000.0)

if __name__ == "__main__":
    main()

