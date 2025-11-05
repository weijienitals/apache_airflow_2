from pymongo import MongoClient
import json
import os

# ===== CONFIGURATION =====
JSON_FILE = '/Users/weijiechean/apache-airflow/dags/financial_markets.json'
MONGO_URI = 'mongodb://localhost:27017/' 
DATABASE_NAME = 'youtube_data'
COLLECTION_NAME = 'financial_markets'  

def load_json_data(filename):
    """Load data from JSON file"""
    with open(filename, 'r', encoding='utf-8') as file:
        data = json.load(file)
    print(f"Loaded {len(data)} videos from JSON")
    return data

def insert_to_mongodb(data):
    """Insert data into MongoDB"""
    try:
        # Connect to MongoDB
        client = MongoClient(MONGO_URI)
        db = client[DATABASE_NAME]
        collection = db[COLLECTION_NAME]
        
        # Delete existing data in collection (to avoid duplicates)
        collection.delete_many({})
        print("Cleared existing data from collection")
        
        # Insert new data
        result = collection.insert_many(data)
        print(f"Inserted {len(result.inserted_ids)} documents into MongoDB")
        
        # Verify insertion
        count = collection.count_documents({})
        print(f"Total documents in collection: {count}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"Error inserting to MongoDB: {e}")
        return False

def delete_json_file(filename):
    """Delete the JSON file after successful insertion"""
    try:
        if os.path.exists(filename):
            os.remove(filename)
            print(f"Deleted JSON file: {filename}")
        else:
            print(f"JSON file not found: {filename}")
    except Exception as e:
        print(f"Error deleting JSON file: {e}")

def main():
    # Load data from JSON
    data = load_json_data(JSON_FILE)
    
    # Insert to MongoDB
    success = insert_to_mongodb(data)
    
    # Delete JSON file if insertion was successful
    if success:
        delete_json_file(JSON_FILE)
        print("Done!")
    else:
        print("Failed to insert data. JSON file not deleted.")

if __name__ == "__main__":
    main()