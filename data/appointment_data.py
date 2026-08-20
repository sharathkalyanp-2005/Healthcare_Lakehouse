from pymongo import MongoClient
import os
from faker import Faker
import random
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from patient_data import la, pi
from doctor_data import di

# Load environment variables
load_dotenv()
fake = Faker()

# MongoDB connection
mongo_string_connection = os.getenv("MONGO_URL")
database_name = os.getenv("MONGO_DB")

client = MongoClient(mongo_string_connection)
database = client[database_name]
appointment_collection = database["appointments"]

# Appointment reasons
reasons = [
    "General Checkup", "Fever", "Back Pain", "Flu Symptoms",
    "Skin Rash", "Headache", "Routine Follow-up", "Blood Pressure Check",
    "Diabetes Management", "Chest Pain", "Stomach Ache", "Allergy Consultation",
    "Medication Review", "Joint Pain", "Respiratory Issues", "Eye Checkup",
    "Dental Consultation", "Vaccination", "Pre-surgery Evaluation", "Post-surgery Follow-up",
    "Mental Health Consultation", "Weight Management", "Pregnancy Checkup",
    "Physical Therapy Session", "Lab Test Review"
]

appointments = []
month = 10
year = 2025

for day in range(1, 31):
    current_date = datetime(year, month, day, tzinfo=timezone.utc)
    num_appointments = random.randint(7, 20)

    for i in range(num_appointments):
        appointment_date=random.choice(la)
        timestamp=current_date.strftime("%Y-%m-%d %H:%M:%S")
        # Determine status based on date comparison
        if appointment_date > current_date:
            status = "Scheduled"
        else:
            status = random.choice(["Completed", "Cancelled"])

        appointments.append({
            "appointment_id": f"A{4000 + i}",
            "patient_id": random.choice(pi),
            "doctor_id": random.choice(di),
            "appointment_date": appointment_date.strftime("%Y-%m-%d"),
            "status": status,
            "reason": random.choice(reasons),
            "created_at": timestamp,
            "last_updated": timestamp
        })



appointment_collection.insert_many(appointments)
