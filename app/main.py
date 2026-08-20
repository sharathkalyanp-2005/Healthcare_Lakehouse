import os
from dotenv import load_dotenv
from pymongo import MongoClient
from fastapi import FastAPI, Query, HTTPException
from datetime import datetime, timedelta
from bson import ObjectId

# -------------------------------
# Load environment variables
# -------------------------------
load_dotenv()

mongo_string_connection = os.getenv("MONGO_URL")
database_name = os.getenv("MONGO_DB")

if not mongo_string_connection or not database_name:
    raise Exception("MongoDB connection info is missing in environment variables")

# -------------------------------
# MongoDB connection
# -------------------------------
try:
    client = MongoClient(mongo_string_connection, serverSelectionTimeoutMS=10000)
    db = client[database_name]
    client.server_info()  # test connection
except Exception as e:
    raise Exception(f"MongoDB connection failed: {e}")

# -------------------------------
# FastAPI initialization
# -------------------------------
app = FastAPI(title="Healthcare Data Lakehouse API")

# Optionally, fetch collection names dynamically
collections_list = [
    "patients", "doctors", "lab_tests",
    "departments", "hospitals", "prescriptions", "appointments"
]

# -------------------------------
# Helper Functions
# -------------------------------
def serialize_document(doc):
    """Convert ObjectIds and nested structures to serializable JSON."""
    if isinstance(doc, list):
        return [serialize_document(d) for d in doc]
    elif isinstance(doc, dict):
        new_doc = {}
        for k, v in doc.items():
            if isinstance(v, ObjectId):
                new_doc[k] = str(v)
            elif isinstance(v, (dict, list)):
                new_doc[k] = serialize_document(v)
            elif isinstance(v, datetime):
                new_doc[k] = v.strftime("%Y-%m-%d %H:%M:%S")
            else:
                new_doc[k] = v
        return new_doc
    return doc


def parse_date(date_str, is_end=False):
    """Parse YYYY-MM-DD into datetime object, inclusive for end_date."""
    try:
        dt = datetime.strptime(date_str, "%Y-%m-%d")
        if is_end:
            dt = dt + timedelta(days=1) - timedelta(seconds=1)
        return dt
    except ValueError:
        raise HTTPException(status_code=400, detail="Date must be in format YYYY-MM-DD")


def fetch_collection_data(collection_name, start_date=None, end_date=None, page=1, limit=100):

    coll = db[collection_name]
    skip_count = (page - 1) * limit

    if not start_date and not end_date:
        cursor = coll.find({}).sort("created_at", 1).skip(skip_count).limit(limit)
        data = [serialize_document(doc) for doc in cursor]
    else:
        # Fetch all docs, filter in Python for string or datetime created_at
        all_docs = list(coll.find({}))
        filtered = []
        start_dt = parse_date(start_date) if start_date else None
        end_dt = parse_date(end_date, is_end=True) if end_date else None
        for doc in all_docs:
            val = doc.get("created_at")
            doc_dt = None
            if isinstance(val, datetime):
                doc_dt = val
            elif isinstance(val, str):
                # Try both formats
                for fmt in ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S"]:
                    try:
                        doc_dt = datetime.strptime(val, fmt)
                        break
                    except Exception:
                        continue
            if doc_dt:
                if start_dt and doc_dt < start_dt:
                    continue
                if end_dt and doc_dt > end_dt:
                    continue
            elif start_dt or end_dt:
                continue  # skip if can't parse date but filter is set
            filtered.append(doc)
        # Sort and paginate
        filtered.sort(key=lambda x: x.get("created_at", ""))
        data = [serialize_document(doc) for doc in filtered[skip_count:skip_count+limit]]

    # Compute latest_created_at for incremental DAG
    latest_created_at = None
    if data:
        created_dates = []
        for d in data:
            if "created_at" in d:
                val = d["created_at"]
                try:
                    if isinstance(val, str):
                        for fmt in ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S"]:
                            try:
                                created_dates.append(datetime.strptime(val, fmt))
                                break
                            except Exception:
                                continue
                    elif isinstance(val, datetime):
                        created_dates.append(val)
                except Exception:
                    continue
        if created_dates:
            latest_created_at = max(created_dates).isoformat()

    return data, latest_created_at

# -------------------------------
# API Endpoints
# -------------------------------
@app.get("/")
def root():
    return {"message": "Healthcare Data Lakehouse API is running"}


@app.get("/{collection}")
def get_collection(
    collection: str,
    start_date: str = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: str = Query(None, description="End date (YYYY-MM-DD)"),
    page: int = Query(1, description="Page number"),
    limit: int = Query(100, description="Items per page")
):
    if collection not in collections_list:
        raise HTTPException(status_code=400, detail=f"Invalid collection. Choose from: {collections_list}")

    data,latest_created_at = fetch_collection_data(collection, start_date, end_date, page, limit)

    return {
        "collection": collection,
        "count": len(data),
        "page": page,
        "limit": limit,
        "latest_created_at": latest_created_at,
        "data": data
    }
