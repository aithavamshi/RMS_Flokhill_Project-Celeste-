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

# MARKDOWN ********************

# **GET**

# CELL ********************

import requests
import pandas as pd 
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url =  "https://restapi8.rmscloud.com/guests/2830?modelType=basic" #url 
params = {"limit": 100, "offset": 0}


resp = requests.get(url, headers=headers, params=params )


print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
print("Body:", resp.text[:1000])
print("JSON:", resp.json())
# Get data
data = resp.json()

# Create Spark session
spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)

# Show first few rows
#df.show()

# Save to Fabric
df.write.mode("overwrite").saveAsTable("rms_guest_details") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Post**

# CELL ********************

#POST CODE WITH PARAMS For HORSE

import requests
import pandas as pd

token = auth["token"]   # already generated

headers = {
    "authtoken": token,                  # RMS expects authtoken
    "Accept": "application/json",
    "Content-Type": "application/json"
}

url = "https://restapi8.rmscloud.com/reservations/search?limit=100&modelType=basic&offset=0" #url

params = {
    "limit": 100,
    "offset": 0
}

payload = {
  "areaIds": [
   92
  ],
  "arriveFrom": "2025-12-12 00:00:00",
  "arriveTo": "2026-01-30 00:00:00",
  "propertyIds": [
    1
  ]
}

resp = requests.post(url, headers=headers, json=payload)

print("Status:", resp.status_code)

print("Body:", resp.text[:1000])

try:
    data = resp.json()
    df = pd.DataFrame(data)
    
    # Filter rows where notes contain 'Horse' (case-insensitive, null-safe)
    horse_df = df[df["notes"].str.contains("horse", case=False, na=False)]

# Select required columns
    horse_df = horse_df[
      [
         "groupReservationId",
         "guestId",
         "notes",
         "arrivalDate",
         "departureDate"
      ]
    ]   

    # Optional: reset index for clean output
    horse_df = horse_df.reset_index(drop=True)

    # Print result
    print(horse_df)

    spark = SparkSession.builder.appName("RMS").getOrCreate()

    # Convert to Spark DataFrame
    df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)

    # Show first few rows
    #df.show()

    # Save to Fabric
    df.write.mode("overwrite").saveAsTable("rms_reser") 

except Exception:pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **pagination**

# CELL ********************

all_rows = []
offset = 0
limit = 100

while True:
    resp = requests.post(url, headers=headers, params={"limit": limit, "offset": offset}, json=payload)
    data = resp.json()
    
    if not data:
        break

    all_rows.extend(data)
    offset += limit


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Token generation**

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
print("TOKEN:", token[:500], "...")
token = auth["token"]           



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **availableAreas**

# CELL ********************

#POST CODE WITH PARAMS For HORSE

import requests
import pandas as pd

token = auth["token"]   # already generated

headers = {
    "authtoken": token,                  # RMS expects authtoken
    "Accept": "application/json",
    "Content-Type": "application/json"
}

url = "https://restapi8.rmscloud.com/availableAreas" #url

params = {
    "limit": 100,
    "offset": 0
}

payload = {
  #"areaIds": [92],
  "dateFrom": "2025-12-12 00:00:00",
   "dateTo": "2026-01-30 00:00:00",
  "propertyIds": [1],
  "categoryIds": [
  1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 
  19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34,
  35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50]
}

resp = requests.post(url, headers=headers, json=payload)

print("Status:", resp.status_code)

print("Body:", resp.text[:1000])

try:
    data = resp.json()
    df = pd.DataFrame(data)
    
    # Filter rows where notes contain 'Horse' (case-insensitive, null-safe)
    horse_df = df[df["notes"].str.contains("horse", case=False, na=False)]

# Select required columns
    horse_df = horse_df[
      [
         "groupReservationId",
         "guestId",
         "notes",
         "arrivalDate",
         "departureDate"
      ]
    ]   

    # Optional: reset index for clean output
    horse_df = horse_df.reset_index(drop=True)

    # Print result
    print(horse_df)

    spark = SparkSession.builder.appName("RMS").getOrCreate()

    # Convert to Spark DataFrame
    df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)

    # Show first few rows
    #df.show()

    # Save to Fabric
    df.write.mode("overwrite").saveAsTable("rms_availableAreas") 

except Exception:pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ****

# MARKDOWN ********************

# **Activities_reservations**

# CELL ********************

import requests
import pandas as pd
from pyspark.sql import SparkSession

# =====================================================
# CONFIG
# =====================================================
BASE_URL = "https://restapi8.rmscloud.com/reservations/search"

TOKEN = auth["token"]   # already generated RMS token

HEADERS = {
    "authtoken": TOKEN,
    "Accept": "application/json",
    "Content-Type": "application/json"
}

LIMIT = 100
OFFSET = 0
PROPERTY_ID = 1

AREA_IDS = [
     83,86,87,88,89,90,91,92,93,96,97,98,100,101,144,145,146,148,152,157,158,159,160,161,162,163
,164,166,177,178,195,153,84,167,168,94,99,149,117,151,85
]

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
        "areaIds": AREA_IDS,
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
    .saveAsTable("Activities_reservations")

print("\n✅ Saved to Lakehouse table: Activities_reservations")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **areas with new code**

# CELL ********************

import requests
import pandas as pd

BASE_URL = "https://restapi12.rmscloud.com/areas"

TOKEN = auth["token"]   # RMS auth token

HEADERS = {"authtoken": TOKEN,"Accept": "application/json"}

LIMIT = 100
OFFSET = 0
PROPERTY_ID = 1

all_records = []

while True:
    params = {
        "limit": LIMIT,
        "offset": OFFSET,
        "modelType": "basic",
        "propertyId": PROPERTY_ID
    }

    resp = requests.get(BASE_URL,headers=HEADERS,params=params,timeout=60)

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

areas_df = pd.DataFrame(all_records)

print("\nTOTAL ROWS:", len(areas_df))
print("COLUMNS:")
print(areas_df.columns.tolist())

spark_df = spark.createDataFrame(areas_df)
spark_df.write.format("delta").mode("overwrite").saveAsTable("new_areas")
print("\n✅ Saved to Lakehouse table: new_areas")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Total reservations**

# CELL ********************

import requests
import pandas as pd

# =====================================================
# CONFIG
# =====================================================
BASE_URL = "https://restapi8.rmscloud.com/reservations/search"

TOKEN = auth["token"]   # RMS auth token

HEADERS = {
    "authtoken": TOKEN,
    "Accept": "application/json",
    "Content-Type": "application/json"
}

LIMIT = 100
OFFSET = 0
all_records = []

# =====================================================
# PAGINATION LOOP
# =====================================================
while True:
    params = {
        "limit": LIMIT,
        "offset": OFFSET,
        "modelType": "basic"
    }

    payload = {
        "propertyIds": [1]   # remove if you want ALL properties
    }

    resp = requests.post(
        BASE_URL,
        headers=HEADERS,
        params=params,
        json=payload,
        timeout=60
    )

    resp.raise_for_status()
    data = resp.json()

    print(f"Fetched {len(data)} records at offset {OFFSET}")

    if not data:
        break

    all_records.extend(data)

    if len(data) < LIMIT:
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
# SAVE TO FABRIC LAKEHOUSE (DELTA TABLE)
# =====================================================
spark_df = spark.createDataFrame(reservations_df)

spark_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("fact_reservations")

print("\n✅ Saved to Lakehouse table: fact_reservations")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **rms_glAccountCodes**

# CELL ********************

import requests
import pandas as pd 
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url =  "https://restapi8.rmscloud.com/glAccountCodes?limit=100&offset=0"#"https://restapi8.rmscloud.com/bookingSources?limit=100&offset=0" #url 
params = {"limit": 100, "offset": 0}


resp = requests.get(url, headers=headers, params=params )


print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
print("Body:", resp.text[:1000])
print("JSON:", resp.json())
# Get data
data = resp.json()

# Create Spark session
spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)

# Show first few rows
#df.show()

# Save to Fabric
df.write.mode("overwrite").saveAsTable("rms_glAccountCodes") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Report occupancy**

# CELL ********************

import requests
import pandas as pd 

headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/occupancy" #"https://restapi8.rmscloud.com/reports/nightAudit" #       
params = {"limit": 100, "offset": 0}

payload = {
  #"dailyBreakdown":True,
  "dateFrom": "2025-12-23T00:00:00Z",
  "dateTo": "2025-12-23T00:00:00Z",
  # "dayOfTheWeek": ["all"],
  "propertyIds":[1]
  ,"categoryIds":[3,4,5,6,7,9]

}
resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
rows = data["Breakdown"] 
# Create Spark session
spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([rows]) if isinstance(rows, dict) else spark.createDataFrame(rows)

# Show first few rows
df.show()
print(type(rows))

# Save to Fabric
df.write.mode("overwrite").saveAsTable("rms_report_today_occupancy") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **night audits**

# CELL ********************

import requests
import pandas as pd 
#import json
#import re
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/nightAudit"        
params = {"limit": 100, "offset": 0}

payload = {
  "propertyId": 1,
  "rundate": "2025-07-18"
}


resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
#print(data)
rows = data["summary"] 
print(rows)
# Create Spark session

spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([rows]) if isinstance(data, dict) else spark.createDataFrame(rows)

# Show first few rows
#df.show()
print(type(rows))

# Save to Fabric
df.write.mode("overwrite").saveAsTable("nightAudit") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **historyForecast**

# CELL ********************

import requests
import pandas as pd 
#import json
#import re
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/historyForecast"        
params = {"limit": 100, "offset": 0}

payload = {
    "categoryIds": [3,4,5,6,7,9],
  "dateFrom": "2025-12-23 00:00:00",
  "dateTo": "2025-12-23 00:00:00",
  "operationalRevenue": "gross",
  "propertyIds": [1]
}

resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
#print(data)
rows = data["Breakdown"] 
#print(rows)
# Create Spark session

spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([rows]) if isinstance(rows, dict) else spark.createDataFrame(rows)

# Show first few rows
#df.show()
print(type(rows))

# Save to Fabric
df.write.mode("overwrite").saveAsTable("historyForecast") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **areaIncomeSummary**

# CELL ********************

import requests
import pandas as pd 
#import json
#import re
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/areaIncomeSummary"        
params = {"limit": 100, "offset": 0}

payload = {
  "dateFrom": "2025-12-23 00:00:00",
  "dateTo": "2025-12-23 00:00:00",
  "areaIds": [3,14,15,16,17,18,19,20,21,22,23,24,33,34,35,36],
  "reservationStatusIds": [0, 1,2,3]
}

resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
#print(data)
rows = data["reportData"] 
print(rows)
# Create Spark session

spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([rows]) if isinstance(rows, dict) else spark.createDataFrame(rows)

# Show first few rows
#df.show()
print(type(rows))

# Save to Fabric
df.write.mode("overwrite").saveAsTable("report_areaIncomeSummary") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Pace**

# CELL ********************

import requests
import pandas as pd 
#import json
#import re
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/pace"
params = {"limit": 100, "offset": 0}

payload ={
  "categoryIds": [3,4,7,9],
  "compareTo": "lastYear",
 #"dailyBreakdown":True,
  "dateFrom": "2025-11-01T00:00:00Z",
  "dateTo": "2025-11-30T00:00:00Z",
  "groupBy": "Category",
  "propertyIds": [1],
  #,"roomStatistics": "ignore",
  "reservationDatePriorTo": "2025-11-27"
}


resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
rows = data["report"]

#rows = data["Breakdown"] 
# Create Spark session
#spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
#df = spark.createDataFrame([rows]) if isinstance(rows, dict) else spark.createDataFrame(rows)

# Show first few rows
#df.show()
#print(type(rows))

# Save to Fabric
#df.write.mode("overwrite").saveAsTable("rms_pace1") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************


# CELL ********************

from pyspark.sql.functions import col
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

df = spark.createDataFrame(rows)
print(rows)
df.printSchema()
#df.show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col
# Get keys from one row (safe & fast)
map_keys = df.selectExpr("map_keys(current) as keys").first()["keys"]
map_keys1 = df.selectExpr("map_keys(previous) as keys").first()["keys"]
map_keys2 = df.selectExpr("map_keys(variance) as keys").first()["keys"]
print(map_keys,map_keys1,map_keys2)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

select_cols = [
    "categoryGroupType",
    "categoryGroupTypeId",
    "categoryId",
    "categoryName",
    "propertyId",
    "propertyName"
]

# Loop through each map and each key
for section in ["current", "previous", "variance"]:
    for key in map_keys1:
        select_cols.append(
            col(section)[key].alias(f"{section}_{key}")
        )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_flat = df.select(*select_cols)
df_flat.write.mode("overwrite").saveAsTable("rms_pace_flat") #df_flat


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **reports/performanceII**

# CELL ********************

import requests
import pandas as pd 
#import json
#import re
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/performanceII"
params = {"limit": 100, "offset": 0}

payload ={
  "categoryIds": [3,4,5,6,8,9],
 # "compareTo": "lastYear",
 "dailyBreakdown":True,
   #"categoryIds": [],
  #"comparisonAgainstSameTimeLastYear": true,
  "dateFrom": "2023-12-22 00:00:00",
  "dateTo": "2025-12-22 00:00:00",
  "groupBy": "Category",
  "monthlyBreakdownBy": "grossRevenue",
  "performanceBasedOn": "revenue",
  "propertyIds": [1],
  "showOnlyTop": 10, 
   "reportType": "company",
  "reportTypeOptionIds": [],
  "roomStatistics": "ignore",
  "reservationDatePriorTo": "2020-06-12 00:00:00"
}


resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
print(data)
rows = data["report"]
print(rows)
#rows = data["Breakdown"] 
# Create Spark session
#spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
#df = spark.createDataFrame([rows]) if isinstance(rows, dict) else spark.createDataFrame(rows)

# Show first few rows
#df.show()
#print(type(rows))

# Save to Fabric
#df.write.mode("overwrite").saveAsTable("rms_pace1") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **reports/revenueAndExpense**

# CELL ********************

import requests
import pandas as pd 
#import json
#import re
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/revenueAndExpense"
params = {"limit": 100, "offset": 0}

payload ={
  "dateFrom": "2023-12-22 00:00:00",
  "dateTo": "2025-12-22 00:00:00",
  "propertyIds": [1]
}


resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
print(data)
#rows = data["report"]
#print(rows)
#rows = data["Breakdown"] 
# Create Spark session
#spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
#df = spark.createDataFrame([rows]) if isinstance(rows, dict) else spark.createDataFrame(rows)

# Show first few rows
#df.show()
#print(type(rows))

# Save to Fabric
#df.write.mode("overwrite").saveAsTable("rms_pace1") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **occupancyRevenueComparison**

# CELL ********************

import requests
import pandas as pd 
#import json
#import re
#from pyspark.sql import SparkSession
#from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/reports/occupancyRevenueComparison"
params = {"limit": 100, "offset": 0}

payload ={
    
      "reservationsBetweenStart": "2024-12-22 00:00:00",
      "reservationsBetweenEnd": "2025-12-22 00:00:00",
      "comparedToReservationsBetweenStart": "2024-12-22 00:00:00",
      "comparedToReservationsBetweenEnd": "2023-12-22 00:00:00",
    
  #"dateFrom": "2023-12-22 00:00:00",
  #"dateTo": "2025-12-22 00:00:00",
  "propertyIds": [1]
}


resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
print(data)
#rows = data["report"]
#print(rows)
#rows = data["Breakdown"] 
# Create Spark session
#spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
#df = spark.createDataFrame([rows]) if isinstance(rows, dict) else spark.createDataFrame(rows)

# Show first few rows
#df.show()
#print(type(rows))

# Save to Fabric
#df.write.mode("overwrite").saveAsTable("rms_pace1") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **rms_categories**

# CELL ********************

import requests
import pandas as pd 
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url =  "https://restapi8.rmscloud.com/categories?limit=100&modelType=basic&offset=0&propertyId=1" #url 
params = {"limit": 100, "offset": 0}


resp = requests.get(url, headers=headers, params=params )


print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()

# Create Spark session
spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)

# Show first few rows
#df.show()

# Save to Fabric
df.write.mode("overwrite").saveAsTable("rms_categories") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
import pandas as pd 
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url = "https://restapi8.rmscloud.com/labels/area"
#"https://restapi8.rmscloud.com/properties?modelType=basic"
#"https://restapi8.rmscloud.com/users/1?limit=100&offset=0"
#"https://restapi8.rmscloud.com/groupAllotments?offset=0&limit=100&modelType=basic"
#"https://restapi8.rmscloud.com/bookingSources?limit=100&offset=0"   
#"https://restapi8.rmscloud.com/guests/2830/accounts" #url 
params = {"limit": 100, "offset": 0}


resp = requests.get(url, headers=headers, params=params )


print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
print("Body:", resp.text[:1000])
print("JSON:", resp.json())
# Get data
data = resp.json()

# Create Spark session
#spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
#df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)

# Show first few rows
#df.show()

# Save to Fabric
#df.write.mode("overwrite").saveAsTable("rms_guest_details") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

blocks = data["data"]   # this has Statistics + Income blocks
parsed_rows = []

for block in data["data"]:
    grouping = block.get("grouping")
    raw_data = block.get("data")

    if not raw_data:
        continue

    # ✅ CASE 1: data is already a list (BEST CASE)
    if isinstance(raw_data, list):
        for r in raw_data:
            r["grouping"] = grouping
            parsed_rows.append(r)

    # ⚠️ CASE 2: data is a string (old RMS format)
    elif isinstance(raw_data, str):
        json_text = raw_data.replace("=", ":")
        json_text = re.sub(
            r'([{,])\s*([a-zA-Z0-9_]+)\s*:',
            r'\1"\2":',
            json_text
        )

        try:
            records = json.loads(json_text)
            for r in records:
                r["grouping"] = grouping
                parsed_rows.append(r)
        except Exception as e:
            print("Parse failed:", e)



            #-----copy of above 

payload = {
"propertyIds":[1],
"runDate":"2025-12-19 00:00:00"
}

payload = {
  "runDate":"2025-19-12 00:00:00",
  #"arriveFrom": "2025-01-12 00:00:00",
  #"arriveTo": "2025-12-15 00:00:00",
  "propertyIds":[1]
  #,"categoryIds":[3,4,5,6,7,9]

}


            print(type(data))
#print("Top-level keys:", data.keys())

print("Total rows parsed:", len(data))
spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame(data)
#df.printSchema()
#df.show(5, truncate=False)
df.write.mode("overwrite").saveAsTable("rms_report_occupancy")#.option("overwriteSchema", "true")
#____
# data is a dict, real rows are inside "data"
#rows = data["data"]

#from pyspark.sql import SparkSession

#spark = SparkSession.builder.appName("RMS").getOrCreate()

#df = spark.createDataFrame(rows)

#df.write.mode("overwrite").saveAsTable("rms_flash_report")#.option("mergeSchema", "true")

#_____
#breakdown_data = data["breakdown"]

# Create Spark session
#spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
#df = spark.createDataFrame([rows]) #if isinstance(data, dict) else spark.createDataFrame(data)

# Show first few rows
#df.show()

# Save to Fabric
#df.write.mode("overwrite").saveAsTable("rms_flash_report") 


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **rms_flash_report2**

# CELL ********************

import requests
import pandas as pd 
import json
import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
  
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url =  "https://restapi8.rmscloud.com/reports/flash"       
params = {"limit": 100, "offset": 0}

payload = {
  "runDate":"2025-12-22 00:00:00",
  "dateFrom": "2025-12-01 00:00:00",
  "dateTo": "2025-12-22 00:00:00",
  #, "arriveFrom": "2025-01-12 00:00:00",
 # "arriveTo": "2025-12-15 00:00:00",
  "propertyIds":[1]
  #,#"categoryIds":[3,4,5,6,7,9]

}

resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
#print("Body:", resp.text[:1000])
#print("JSON:", resp.json())
# Get data
data = resp.json()
print(type(data))
#print("Top-level keys:", data.keys())
blocks = data["data"]   # this has Statistics + Income blocks
parsed_rows = []
for block in data["data"]:
    grouping = block.get("grouping")
    raw_data = block.get("data")

    if not raw_data:
        continue

    # data is already a list
    if isinstance(raw_data, list):
        for r in raw_data:
            r["grouping"] = grouping
            parsed_rows.append(r)

    # data is a string 
    elif isinstance(raw_data, str):
        json_text = raw_data.replace("=", ":")
        json_text = re.sub(
            r'([{,])\s*([a-zA-Z0-9_]+)\s*:',
            r'\1"\2":',
            json_text
        )

        try:
            records = json.loads(json_text)
            for r in records:
                r["grouping"] = grouping
                parsed_rows.append(r)
        except Exception as e:
            print("Parse failed:", e)

print("Total rows parsed:", len(parsed_rows))
spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame(parsed_rows)
#df.printSchema()
#df.show(5, truncate=False)
df.write.mode("overwrite").saveAsTable("rms_flash_report2")#.option("overwriteSchema", "true")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **dim date with reservations**

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

fact_df = spark.table("activities_reservations")

fact_df.select("arrivalDate", "departureDate").show(5, truncate=False)


fact_df = (
    fact_df
    .withColumn(
        "arrival_dt",
        F.to_timestamp("arrivalDate", "yyyy-MM-dd HH:mm:ss")
    )
    .withColumn(
        "departure_dt",
        F.to_timestamp("departureDate", "yyyy-MM-dd HH:mm:ss")
    )
)

date_bounds = fact_df.select(
    F.to_date(F.min("arrivalDate")).alias("min_date"),
    F.to_date(F.max("departureDate")).alias("max_date")
).collect()[0]

min_date = date_bounds["min_date"]
max_date = date_bounds["max_date"]

print(min_date, max_date)

dim_date = (
    spark
    .range(1)
    .select(
        F.explode(
            F.sequence(
                F.lit(min_date),
                F.lit(max_date),
                F.expr("interval 1 day")
            )
        ).alias("Date")
    )
)


dim_date = (
    dim_date
    .withColumn("Year", F.year("Date"))
    .withColumn("Quarter_No", F.quarter("Date"))
    .withColumn("Month", F.month("Date"))
    .withColumn("Day", F.dayofmonth("Date"))
    .withColumn("Month_Name", F.date_format("Date", "MMMM"))
)


nz_today = (
    spark
    .range(1)
    .select(
        F.to_date(
            F.from_utc_timestamp(F.current_timestamp(), "Pacific/Auckland")
        ).alias("NZToday")
    )
    .collect()[0]["NZToday"]
)


dim_date = dim_date.withColumn(
    "Is_Today",
    F.when(F.col("Date") == F.lit(nz_today), 1).otherwise(0)
)


dim_date.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("Dim_Date")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **dim date with range**

# CELL ********************

from pyspark.sql.functions import (
    explode, sequence, year, month, quarter,
    weekofyear, date_format, dayofweek, trunc,
    current_timestamp, from_utc_timestamp, col, lit
)

# ----------------------------------------------------
# 1. Get CURRENT DATE IN NEW ZEALAND
# ----------------------------------------------------
nz_today_df = spark.sql("""
SELECT
    CAST(from_utc_timestamp(current_timestamp(), 'Pacific/Auckland') AS DATE) AS nz_today
""")

nz_today = nz_today_df.collect()[0]["nz_today"]

print(f"NZ Today = {nz_today}")

# ----------------------------------------------------
# 2. Generate date range (anchored to NZ)
#    You can adjust years as needed
# ----------------------------------------------------
df = spark.sql(f"""
SELECT explode(
    sequence(
        to_date('2024-01-01'),
        to_date('2027-12-31'),
        interval 1 day
    )
) AS Date
""")

# ----------------------------------------------------
# 3. Build Dim_Date with NZ-safe attributes
# ----------------------------------------------------
df = (
    df
    .withColumn("Year", year("Date"))
    .withColumn("Month", month("Date"))
    .withColumn("MonthName", date_format("Date", "MMMM"))
    .withColumn("Quarter", quarter("Date"))
    .withColumn("WeekOfYear", weekofyear("Date"))
    .withColumn("DayName", date_format("Date", "E"))
    .withColumn("DayOfWeekNum", dayofweek("Date"))
    .withColumn(
        "IsWeekday",
        ((dayofweek("Date") != 1) & (dayofweek("Date") != 7)).cast("int")
    )
    .withColumn("WeekStartDate", trunc("Date", "week"))
    .withColumn("MonthStartDate", trunc("Date", "month"))
    .withColumn("YearStartDate", trunc("Date", "year"))
    # ---- NZ guarantees ----
    .withColumn("IsTodayNZ", (col("Date") == lit(nz_today)).cast("int"))
    .withColumn("IsFutureNZ", (col("Date") > lit(nz_today)).cast("int"))
)

# ----------------------------------------------------
# 4. Write Delta table to Lakehouse
# ----------------------------------------------------
df.write.mode("overwrite").format("delta").saveAsTable("dim_date_range")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
