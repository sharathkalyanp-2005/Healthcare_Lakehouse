from pymongo import MongoClient
import os
from faker import Faker
import random
from datetime import datetime,timedelta,timezone
from dotenv import load_dotenv

#load enviroment variables
load_dotenv()
fake = Faker()

mongo_string_connection = os.getenv("MONGO_URL")
database_name = os.getenv("MONGO_DB")

client = MongoClient(mongo_string_connection)
database = client[database_name]
hospital_collection = database["hospitals"]

# Data creation
cmonth=10
cyear=2025
hospitals = []
for i in range(1,31):
    now = datetime(cyear,cmonth,i,tzinfo=timezone.utc)
    a=random.randint(7,20)
    timestamp=now.strftime("%Y-%m-%d %H:%M:%S")
    for i in range(a):
        year = random.randint(1970, 2015)
        month = random.randint(1, 12)
        day = random.randint(1, 28)
        opened_at = datetime(year, month, day).strftime("%Y-%m-%d")
        hospitals.append({
            "hospital_id": f"H{1000+i}",
            "hospital_name": fake.company() + " Hospital",
            "location": fake.city(),
            "phone": f"+91-{random.randint(6000000000, 9999999999)}",
            "opened_at": opened_at,
            "created_at": timestamp,
            "last_updated": timestamp
        })


hospital_collection.insert_many(hospitals)