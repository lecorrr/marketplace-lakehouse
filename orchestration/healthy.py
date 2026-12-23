"""Whether a part of Airflow is alive, for Docker. The API server knows of every heartbeat."""

import json
import sys
from urllib.request import urlopen

with urlopen("http://airflow-api:8080/api/v2/monitor/health", timeout=5) as answer:
    health = json.load(answer)
sys.exit(health[sys.argv[1]]["status"] != "healthy")
