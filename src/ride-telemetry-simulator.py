import uuid
import json
import datetime
import time
import random

import faker as Faker
from kafka import KafkaProducer, JsonSerializer

faker = Faker.Faker()

ZONES = {"ZONE_CENTRAL", "ZONE_EAST", "ZONE_SOUTH", "ZONE_WEST", "ZONE_KORANGI","ZONE_MALIR", "ZONE_KEMARI"}
COORDINATES = {zone: [(float(faker.latitude()), float(faker.longitude())) for _ in range(10)] for zone in ZONES}

def _generate_event_time(ingestion_time: datetime.datetime) -> datetime.datetime:
    """
    Generate a random event time that is earlier than the ingestion time.
    """
    # Generate a random timedelta between 1 second and 5 minutes
    delta_seconds = random.randint(1, 300)
    event_time = ingestion_time - datetime.timedelta(seconds=delta_seconds)
    return event_time

def _generate_coordinates(zone_id: str) -> tuple:
    """
    Generate random coordinates within the specified zone.
    """
    if zone_id not in COORDINATES:
        raise ValueError(f"Invalid zone_id: {zone_id}")
    return random.choice(COORDINATES[zone_id])

def generate_ride_telemetry_event() -> dict:
    """
    Generate a ride telemetry event with random data.
    """
    event_id = "tel_" + str(uuid.uuid4())
    event_type = "RIDE_TELEMETRY"
    event_time = _generate_event_time(datetime.datetime.now()).isoformat() + "Z"
    ingestion_time = datetime.datetime.now().isoformat() + "Z"
    trip_id = "trp_" + str(Faker.Faker().random_int(min=100000, max=999999))
    driver_id = "drv_" + str(Faker.Faker().random_int(min=1000, max=9999))
    zone = faker.random_element(elements=list(ZONES))
    zone_id = zone + "_" + str(Faker.Faker().random_int(min=1, max=10)).zfill(2)
    vehicle_type = faker.random_element(elements=("STANDARD", "PREMIUM", "LUXURY"))
    ride_status = faker.random_element(elements=("IN_PROGRESS", "COMPLETED", "CANCELLED"))
    coordinates = _generate_coordinates(zone)
    telemetry = {
        "latitude": coordinates[0],
        "longitude": coordinates[1],
        "speed_kmh": round(faker.random_number(digits=2, fix_len=True) + random.random(), 1),
        "distance_delta_km": round(faker.random_number(digits=1, fix_len=True) + random.random(), 2),
        "base_fare_rate_per_km": round(faker.random_number(digits=1, fix_len=True) + random.random(), 2)
    }
    schema_version = "1.0"

    telemetry_event = {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": event_time,
        "ingestion_time": ingestion_time,
        "trip_id": trip_id,
        "driver_id": driver_id,
        "zone_id": zone_id,
        "vehicle_type": vehicle_type,
        "ride_status": ride_status,
        "telemetry": telemetry,
        "schema_version": schema_version
    }

    return telemetry_event  


TRIGGERS = ("HIGH_DEMAND_WEATHER", "EVENT_CONGESTION","ROAD_CLOSURE", "HOLIDAY_SEASON", "PUBLIC_TRANSPORT_STRIKE")
DURATIONS = {trigger: duration for trigger, duration in zip(TRIGGERS, [7200, 5400, 3600, 3600, 1500])}

def generate_price_surge_event() -> dict:
    """
    Generate a price surge event with random data.
    """
    trigger_reason = faker.random_element(elements=TRIGGERS)
    duration = DURATIONS[trigger_reason]
    
    event_id = "surge_" + str(uuid.uuid4())
    event_type = "SURGE_UPDATE"
    event_time = _generate_event_time(datetime.datetime.now()).isoformat() + "Z"
    valid_until = (datetime.datetime.now() + datetime.timedelta(seconds=duration)).isoformat() + "Z"
    zone_id = faker.random_element(elements=list(ZONES)) + "_" + str(Faker.Faker().random_int(min=1, max=10)).zfill(2)
    vehicle_type = faker.random_element(elements=("STANDARD", "PREMIUM", "LUXURY"))
    surge_multiplier = round(random.uniform(1.0, 3.0), 2)
    supply_demand_metrics = {
        "active_riders_requesting": faker.random_int(min=50, max=200),
        "available_drivers": faker.random_int(min=10, max=100),
        "trigger_reason": trigger_reason
    }
    schema_version = "1.0"
    
    surge_event = {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": event_time,
        "valid_until": valid_until,
        "zone_id": zone_id,
        "vehicle_type": vehicle_type,
        "surge_multiplier": surge_multiplier,
        "supply_demand_metrics": supply_demand_metrics,
        "schema_version": schema_version
    }

    return surge_event

def _insert_events_into_kafka(producer, start_time: float):
    """
    Insert the generated events into Kafka topics.
    """
    while True:
        current_time = time.time()
        if (current_time - start_time) <= 1800:
            time.sleep(10)
            telemetry_event = generate_ride_telemetry_event()
            producer.send('ride_telemetry', telemetry_event)
            producer.flush()
        else:
            break
def main():
    """
    Main function to generate and print ride telemetry and price surge events.
    """
    
    producer = KafkaProducer(bootstrap_servers='localhost:9092', value_serializer=JsonSerializer())
    # Generate and print a ride telemetry event
    start_time = time.time()
    _insert_events_into_kafka(producer, start_time)
    
if __name__ == "__main__":
    main()