# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "c9c6946a-e81b-4940-8837-39f5bbc14edc",
# META       "default_lakehouse_name": "RMS_LH",
# META       "default_lakehouse_workspace_id": "634754f9-d03b-49c2-939a-cc166969d0bb",
# META       "known_lakehouses": [
# META         {
# META           "id": "c9c6946a-e81b-4940-8837-39f5bbc14edc"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import SparkSession
import requests
import json

#Get Auth Token
url = "https://restapi12.rmscloud.com" 
payload = {
    "agentId": 1240,
    "agentPassword": "q8!pdesAntn",
    "clientId": 19426,
    "clientPassword": "N*q86iP!",         
    "moduleType": ["Datawarehouse"]
}
auth_url = "https://restapi12.rmscloud.com/authToken"

response = requests.post(auth_url, json=payload)

print("Status:", response.status_code)
print("Raw Response:", response.text)   
auth = response.json() 
token = auth["token"]
print("TOKEN:", token[:100], "...")
token = auth["token"]           



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
from pyspark.sql import SparkSession

headers = {
    "authtoken": token,
    "Accept": "application/json"
}

#reservations_df = spark.table("rms_horse_riding")

# Extract unique guest IDs
#guest_ids = (reservations_df.select("guestId").where("guestId IS NOT NULL").rdd.map(lambda r: r.guestId).collect())

#print(guest_ids)

guest_records = []

for guest_id in guest_ids:
    url = f"https://restapi8.rmscloud.com/guests/?modelType=basic" #{guest_id}
    resp = requests.get(url, headers=headers)

    if resp.status_code == 200 and resp.text.strip():
        guest_json = resp.json()

        #  FLATTEN RESPONSE
        if isinstance(guest_json, list):
            guest_records.extend(guest_json)
        else:
            guest_records.append(guest_json)
    else:
        print(f"Guest {guest_id} returned no data")

print("Total guests fetched:", len(guest_records))
#print(type(guest_records[0]))  # should be dict

spark = SparkSession.builder.getOrCreate()

df_spark = spark.createDataFrame(guest_records)

#df_spark.printSchema()
#df_spark.show(5)
df_spark.write.mode("overwrite").saveAsTable("rms_new_guest_details")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **new distinct ids**

# CELL ********************

import requests
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# =====================================================
# CONFIG
# =====================================================
spark = SparkSession.builder.getOrCreate()

HEADERS = {
    "authtoken": token,
    "Accept": "application/json"
}

# =====================================================
# STEP 1: READ RESERVATIONS
# =====================================================
reservations_df = spark.table("activities_reservations")

# =====================================================
# STEP 2: GET DISTINCT GUEST IDS (IMPORTANT)
# =====================================================
guest_ids = (
    reservations_df
    .select("guestId")
    .where(col("guestId").isNotNull())
    .distinct()                     # ✅ THIS IS KEY
    .rdd
    .map(lambda r: r.guestId)
    .collect()
)

print("Total distinct guest IDs:", len(guest_ids))

# =====================================================
# STEP 3: FETCH GUEST DATA
# =====================================================
guest_records = []

for guest_id in guest_ids:
    url = f"https://restapi8.rmscloud.com/guests/{guest_id}?modelType=basic"

    resp = requests.get(url, headers=HEADERS, timeout=30)

    if resp.status_code == 200 and resp.text.strip():
        guest_json = resp.json()

        # RMS sometimes returns list OR single object
        if isinstance(guest_json, list):
            guest_records.extend(guest_json)
        elif isinstance(guest_json, dict):
            guest_records.append(guest_json)
    else:
        print(f"Guest {guest_id} returned no data")

print("Total guest records fetched:", len(guest_records))

# =====================================================
# STEP 4: SAVE TO LAKEHOUSE
# =====================================================
guests_df = spark.createDataFrame(guest_records)

guests_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("rms_new_guest_details_acti")

print("✅ Saved to Lakehouse table: rms_new_guest_details")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
import pandas as pd
from pyspark.sql import SparkSession

# =====================================================
# CONFIG
# =====================================================
BASE_URL = "https://restapi8.rmscloud.com/guests/search"

TOKEN = auth["token"]   # already generated RMS token

HEADERS = {
    "authtoken": TOKEN,
    "Accept": "application/json",
    "Content-Type": "application/json"
}

LIMIT = 100
OFFSET = 0
PROPERTY_ID = 1

#AREA_IDS = [83,86,87,88,89,90,91,92,93,96,97,98,100,101,144,145,146,148,152,157,158,159,160
#,161,162,163,164,166,177,178,195,153,84,167,168,94,99,149,117,151,85]

#ARRIVE_FROM = "2025-12-01 00:00:00"
#ARRIVE_TO   = "2025-12-3 00:00:00"

all_records = []

# =====================================================
# PAGINATION LOOP (POST)
# =====================================================
while True:
    params = {
        "limit": LIMIT,
        "offset": OFFSET,
        "modelType": "basic"
    }

    payload = {
       # "areaIds": AREA_IDS,
       # "arriveFrom": ARRIVE_FROM,
       # "arriveTo": ARRIVE_TO,
        "propertyIds": [PROPERTY_ID]
    }

    resp = requests.post(
        BASE_URL,
        headers=HEADERS,
        params=params,
        json=payload,
        timeout=60
    )

    print("Status:", resp.status_code)
    resp.raise_for_status()

    data = resp.json()
    batch_count = len(data)

    print(f"Fetched {batch_count} records at offset {OFFSET}")

    if batch_count == 0:
        break

    all_records.extend(data)

    # Stop if last page
    if batch_count < LIMIT:
        break

    OFFSET += LIMIT

# =====================================================
# CONVERT TO DATAFRAME
# =====================================================
reservations_df = pd.DataFrame(all_records)

print("\nTOTAL ROWS:", len(reservations_df))
print("COLUMNS:")
print(reservations_df.columns.tolist())

# =====================================================
# SAVE TO FABRIC LAKEHOUSE
# =====================================================
spark = SparkSession.builder.appName("RMS_Activities").getOrCreate()

spark_df = spark.createDataFrame(reservations_df)

spark_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("guest")

print("\n✅ Saved to Lakehouse table: Activities_guest")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
