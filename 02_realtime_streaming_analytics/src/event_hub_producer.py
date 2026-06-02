"""
Event Hub Clickstream Producer Simulator
Author: Swathi Kandibedala (Azure Data Engineer)

Description:
Generates mock real-time user clickstream events and writes them either to a local landing
folder (for simulating file streams in Docker) or sends them to Azure Event Hubs.
"""

import time
import json
import random
import os
from datetime import datetime

# Configurations
LANDING_DIR = "/tmp/clickstream_landing"
DEVICE_TYPES = ["mobile", "desktop", "tablet"]
PAGES = [
    "/home", "/products", "/checkout", "/cart", "/search", 
    "/promotions", "/profile", "/order-history"
]

def generate_click_event():
    """Generates a randomized clickstream JSON record."""
    cust_id = f"CUST_{random.randint(1000, 9999)}"
    tx_id = f"TXN_{random.randint(100000, 999999)}"
    
    return {
        "transaction_id": tx_id,
        "customer_id": cust_id,
        "page_url": random.choice(PAGES),
        "click_timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "duration_seconds": random.randint(2, 300),
        "device_type": random.choice(DEVICE_TYPES)
    }

def run_simulation(duration_seconds=60, batch_interval=2):
    """Simulates real-time event ingestion by generating JSON files in a mock directory."""
    print(f"Starting clickstream simulator, writing to: {LANDING_DIR}")
    os.makedirs(LANDING_DIR, exist_ok=True)
    
    start_time = time.time()
    counter = 0
    
    try:
        while time.time() - start_time < duration_seconds:
            # Generate a batch of events
            batch_size = random.randint(3, 8)
            events = [generate_click_event() for _ in range(batch_size)]
            
            # Write batch file to landing directory (representing a micro-batch file landing)
            file_name = f"clickstream_{int(time.time())}_{counter}.json"
            file_path = os.path.join(LANDING_DIR, file_name)
            
            with open(file_path, "w") as f:
                # Write as JSON Lines (JSONL)
                for event in events:
                    f.write(json.dumps(event) + "\n")
                    
            print(f"Generated batch of {batch_size} clickstream events to: {file_name}")
            counter += 1
            time.sleep(batch_interval)
            
    except KeyboardInterrupt:
        print("Simulator stopped.")
    finally:
        print(f"Simulator finished. Created {counter} files.")

if __name__ == "__main__":
    # Run the simulation for 1 minute for local runs
    run_simulation(duration_seconds=60, batch_interval=2)
