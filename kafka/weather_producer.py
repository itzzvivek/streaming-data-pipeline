import json
import time
import requests
from kafka import KafkaProducer

KAFKA_TOPIC = 'weather_data'
KAFKA_SERVER = 'localhost:9092'

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

CITIES = {
    "Delhi": (28.6139, 77.2090),
    "Mumbai": (19.0760, 72.8777),
    "Bangalore": (12.9716, 77.5946),
    "Madhya Pradesh": (22.9734, 78.6569),
}

def fetch_weather_data(city, lat, lon):
    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}&current_weather=true"
    )

    response = requests.get(url).json()
    weather = response.get('current_weather', {})
    return {    
        "city": city,
        "temperature": weather.get('temperature'),
        "windspeed": weather.get('windspeed'),
        "timestamp": weather.get('time')
    }

while True:
    for city, (lat, lon) in CITIES.items():
        weather_data = fetch_weather_data(city, lat, lon)
        producer.send(KAFKA_TOPIC, value=weather_data)
        print(f"Sent data for {city}: {weather_data}")
    time.sleep(30)
