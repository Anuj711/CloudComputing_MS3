import os
import glob
import json
from google.cloud import pubsub_v1

# RE-USE CODE PROVIDED IN MILESTONE 2 AND 3
files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

project_id = "cloud-milestone-1-pub-sub"
subscription_id = "smartMeterProcessed-sub" 

subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

def callback(message):
    data = json.loads(message.data)
    
    # Extract values
    temp = data.get('temperature')
    pressure = data.get('pressure')
    profile = data.get('profile_name')
    humidity = data.get('humidity')
    timestamp = data.get('time')
    
    output = {
        "time": timestamp,
        "profile_name": profile,
        "label": profile,
        "temperature_f": temp,
        "pressure_psi": pressure,
        "humidity": humidity
    }
    
    print(json.dumps(output))

    message.ack()

print(f"Listening for processed messages on {subscription_path}..\n")
streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)

try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()