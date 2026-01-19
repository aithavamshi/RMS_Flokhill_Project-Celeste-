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

# **Get Template**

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

# **Post templet**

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

# **Reservations**

# CELL ********************

import requests
import pandas as pd 
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url =  "https://restapi8.rmscloud.com/reservations/search/?"#limit=100&modelType=basic&offset=0"
params = {#"limit": 100,
 "offset": 0}

payload = {
 
  
 # "arriveFrom": "2025-01-01 00:00:00",
  #"arriveTo": "2029-12-14 23:59:59",
  "propertyIds": [1]
  #,"categoryIds": [3,4,7,6,5,9]


}

resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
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
df.write.mode("overwrite").saveAsTable("rms_reservations") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Attributes**

# CELL ********************

import requests
import pandas as pd 
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url =  "https://restapi8.rmscloud.com/attributes"
params = {"limit": 100, "offset": 0}


resp = requests.get(url, headers=headers, params=params )

#resp = requests.get(url, headers=headers, params=params)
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
df.write.mode("overwrite").saveAsTable("rms_attribute") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# __**Rate**__

# CELL ********************

import pandas as pd
import requests


token = auth["token"]            # do NOT paste actual token here in chat

headers = {
    "authtoken": token,
    "Accept": "application/json"
}

#"https://restapi8.rmscloud.com/reports/occupancy"
url = "https://restapi8.rmscloud.com/categories?limit=100&modelType=basic&offset=0&propertyId=1"#"https://restapi8.rmscloud.com/rates?limit=100&modelType=lite&offset=0"
params = {"limit": 100, "offset": 0}

resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
print("Response headers:", resp.headers)
# print plain text first in case it's not JSON

print("Body:", resp.text[:100])
try:
    #print("JSON:", resp.json())
    data = resp.json()
    # Convert JSON → DataFrame
    df = pd.DataFrame(data)
    print("Total rows:", len(df))
    print(df)
     # Create Spark session
    spark = SparkSession.builder.appName("RMS").getOrCreate()
    # Convert to Spark DataFrame
    df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)
    # Show first few rows
    #df.show()
    # Save to Fabric
    df.write.mode("overwrite").saveAsTable("rms_categories") 
   
except Exception:pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

 # Create Spark session
    spark = SparkSession.builder.appName("RMS").getOrCreate()
    # Convert to Spark DataFrame
    df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)
    # Show first few rows
    #df.show()
    # Save to Fabric
    df.write.mode("overwrite").saveAsTable("rms_rate") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Report_Occupancy**

# CELL ********************

import pandas as pd
import requests


token = auth["token"]            # do NOT paste actual token here in chat

headers = {
    "authtoken": token,
    "Accept": "application/json"
}

#"https://restapi8.rmscloud.com/reports/occupancy"
url =    "https://restapi8.rmscloud.com/reports/occupancy"    #"https://restapi8.rmscloud.com/rates?limit=100&modelType=lite&offset=0"
params = {"limit": 100, "offset": 0}

payload = {
  
  "dateFrom": "2025-09-01T00:00:00Z",
  "dateTo": "2025-09-30T00:00:00Z",
 "propertyIds": [
    1
  ],
  "CategoryIds" : [3,4,5,6,7,9]
}

resp = requests.post(url, headers=headers, json=payload)
print("Status:", resp.status_code)
print("Response headers:", resp.headers)
# print plain text first in case it's not JSON

print("Body:", resp.text[:100])
try:
    #print("JSON:", resp.json())
    data = resp.json()
    # Convert JSON → DataFrame
    df = pd.DataFrame(data)
    print("Total rows:", len(df))
    print(data)
     # Create Spark session
    spark = SparkSession.builder.appName("RMS").getOrCreate()
    # Convert to Spark DataFrame
    df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)
    # Show first few rows
    #df.show()
    # Save to Fabric
    df.write.mode("overwrite").saveAsTable("rms_report_occupancy") 
   
except Exception:pass




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Category**

# CELL ********************

import pandas as pd
import requests


token = auth["token"]            # do NOT paste actual token here in chat

headers = {
    "authtoken": token,
    "Accept": "application/json"
}

#"https://restapi8.rmscloud.com/reports/occupancy"
url =    "https://restapi8.rmscloud.com/reports/occupancy"    #"https://restapi8.rmscloud.com/rates?limit=100&modelType=lite&offset=0"
params = {"limit": 100, "offset": 0}

payload = {
  
  "dateFrom": "2025-03-18T00:00:00Z",
  "dateTo": "2025-03-23T00:00:00Z",
 "propertyIds": [
    1
  ]
}

resp = requests.post(url, headers=headers, json=payload)
print("Status:", resp.status_code)
print("Response headers:", resp.headers)
# print plain text first in case it's not JSON

print("Body:", resp.text[:100])
try:
    #print("JSON:", resp.json())
    data = resp.json()
    # Convert JSON → DataFrame
    df = pd.DataFrame(data)
    print("Total rows:", len(df))
    print(df)
   
except Exception:pass


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **areas**

# CELL ********************

import pandas as pd
import requests


token = auth["token"]            # do NOT paste actual token here in chat

headers = {
    "authtoken": token,
    "Accept": "application/json"
}


url = "https://restapi12.rmscloud.com/areas?limit=100&modelType=basic&offset=0&propertyId=1"
params = {"limit": 100, "offset": 0}

resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
print("Response headers:", resp.headers)
# print plain text first in case it's not JSON

print("Body:", resp.text[:100])
try:
    #print("JSON:", resp.json())
    data = resp.json()
    # Convert JSON → DataFrame
    df = pd.DataFrame(data)
    print("Total rows:", len(df))
    print(df)
except Exception:pass



# Create Spark session
spark = SparkSession.builder.appName("RMS").getOrCreate()

# Convert to Spark DataFrame
df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)

# Show first few rows
#df.show()

# Save to Fabric
df.write.mode("overwrite").saveAsTable("rms_areas") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Flash Report**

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
  "runDate":"2025-12-23 00:00:00",
  #"dateFrom": "2023-12-22 00:00:00",
 # "dateTo": "2025-12-22 00:00:00",
  #, "arriveFrom": "2025-01-12 00:00:00",
 # "arriveTo": "2025-12-15 00:00:00",
  "propertyIds":[1]
  #,"categoryIds":[3,4,7,9]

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
df.write.mode("overwrite").saveAsTable("rms_flash_today_report1")#.option("overwriteSchema", "true")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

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

# **occupancyByArea**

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
url =  "https://restapi8.rmscloud.com/reports/occupancyByArea"    
params = {"limit": 100, "offset": 0}

payload = {
  #"runDate":"2025-01-12 00:00:00",
  "arriveFrom": "2025-01-01 00:00:00",
  "arriveTo": "2025-12-15 00:00:00",
  "propertyIds":[1]
  #,"categoryIds":[4,1,2,3]

}

resp = requests.post(url, headers=headers, json=payload)

#resp = requests.get(url, headers=headers, params=params)
print("Status:", resp.status_code)
#print("Response headers:", resp.headers)

# print plain text first in case it's not JSON
print("Body:", resp.text[:1000])
print("JSON:", resp.json())
# Get data
data = resp.json()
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

print("Total rows parsed:", len(parsed_rows))
spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame(parsed_rows)
#df.printSchema()
#df.show(5, truncate=False)
df.write.mode("overwrite").saveAsTable("rms_flash_report1")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **rms_guest_details**

# CELL ********************

import requests
import pandas as pd 
headers = {
    "authtoken": token,
    "Accept": "application/json"
}

# pass query params via params
url =  "https://restapi8.rmscloud.com/guests/2830?modelType=basic"
params = {"limit": 100, "offset": 0}


resp = requests.get(url, headers=headers, params=params )

#resp = requests.get(url, headers=headers, params=params)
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

# **guest_details_with_account_id**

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

# MARKDOWN ********************

# **Horse riding**

# CELL ********************

import requests
import pandas as pd

token = auth["token"]   # already generated

headers = {
    "authtoken": token,                  # RMS expects authtoken
    "Accept": "application/json",
    "Content-Type": "application/json"
}

url = "https://restapi8.rmscloud.com/reservations/search?limit=100&modelType=basic&offset=0"

params = {
    "limit": 100,
    "offset": 0
}

payload = {
  "areaIds": [
   92
  ],
  "arriveFrom": "2025-12-01 00:00:00",
  "arriveTo": "2025-12-31 00:00:00",
  "propertyIds": [
    1
  ]
}

resp = requests.post(url, headers=headers, json=payload)
print("Status:", resp.status_code)
print("Response headers:", resp.headers)
# print plain text first in case it's not JSON

print("Body:", resp.text[:100])
try:
    #print("JSON:", resp.json())
    data = resp.json()
    # Convert JSON → DataFrame
    df = pd.DataFrame(data)
    print("Total rows:", len(df))
    print(data)
     # Create Spark session
    spark = SparkSession.builder.appName("RMS").getOrCreate()
    # Convert to Spark DataFrame
    df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)
    # Show first few rows
    #df.show()
    # Save to Fabric
    df.write.mode("overwrite").saveAsTable("rms_horse_riding") 
   
except Exception:pass


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **guests**

# CELL ********************




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
import pandas as pd

token = auth["token"]   # already generated

headers = {
    "authtoken": token,                  # RMS expects authtoken
    "Accept": "application/json",
    "Content-Type": "application/json"
}

url = "https://restapi8.rmscloud.com/guests/search/?limit=100&modelType=basic&offset=0" #{guest_ids}

params = {
    "limit": 100,
    "offset": 0
}

payload = {
  "areaIds": [
   92
  ],
  "arriveFrom": "2025-01-01 00:00:00",
  "arriveTo": "2025-12-31 00:00:00",
  "propertyIds": [
    1
  ]
}

resp = requests.post(url, headers=headers, json=payload)
print("Status:", resp.status_code)
print("Response headers:", resp.headers)
# print plain text first in case it's not JSON

print("Body:", resp.text[:100])
try:
    #print("JSON:", resp.json())
    data = resp.json()
    # Convert JSON → DataFrame
    df = pd.DataFrame(data)
    print("Total rows:", len(df))
    print(data)
     # Create Spark session
    spark = SparkSession.builder.appName("RMS").getOrCreate()
    # Convert to Spark DataFrame
    df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)
    # Show first few rows
    #df.show()
    # Save to Fabric
    df.write.mode("overwrite").saveAsTable("rms_guest_details") 
   
except Exception:pass


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
import pandas as pd

token = auth["token"]   # already generated

headers = {
    "authtoken": token,                  # RMS expects authtoken
    "Accept": "application/json",
    "Content-Type": "application/json"
}

url = "https://restapi8.rmscloud.com/guests/{id}=1199?modelType=basic" #{guest_ids}

params = {
    "limit": 100,
    "offset": 0
}

payload = {
  "areaIds": [
   92
  ],
  #"arriveFrom": "2025-01-01 00:00:00",
  #"arriveTo": "2025-12-31 00:00:00",
  "propertyIds": [
    1
  ]
}

resp = requests.post(url, headers=headers,json=payload)         #params=params)
print("Status:", resp.status_code)
print("Response headers:", resp.headers)
# print plain text first in case it's not JSON

print("Body:", resp.text[:100])
try:
    #print("JSON:", resp.json())
    data = resp.json()
    # Convert JSON → DataFrame
    df = pd.DataFrame(data)
    print("Total rows:", len(df))
    print(data)
     # Create Spark session
    #spark = SparkSession.builder.appName("RMS").getOrCreate()
    # Convert to Spark DataFrame
    #df = spark.createDataFrame([data]) if isinstance(data, dict) else spark.createDataFrame(data)
    # Show first few rows
    #df.show()
    # Save to Fabric
    #df.write.mode("overwrite").saveAsTable("rms_guest_details") 
   
except Exception:pass


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **getting ids from reservation table**

# CELL ********************


from pyspark.sql import SparkSession


reservations_df = spark.table("rms_horse_riding")

# Extract unique guest IDs
guest_ids = (
    reservations_df
    .select("guestId")
    .where("guestId IS NOT NULL")
    .rdd
    .map(lambda r: r.guestId)
    .collect()
)

print(guest_ids)
#print("Total unique guests:", len(guest_ids))
# Read reservation table



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Guest details with filtered guest ids from reservations **

# CELL ********************

import requests
from pyspark.sql import SparkSession

headers = {
    "authtoken": token,
    "Accept": "application/json"
}

reservations_df = spark.table("rms_horse_riding")

# Extract unique guest IDs
guest_ids = (
    reservations_df
    .select("guestId")
    .where("guestId IS NOT NULL")
    .rdd
    .map(lambda r: r.guestId)
    .collect()
)

print(guest_ids)

guest_records = []

for guest_id in guest_ids:
    url = f"https://restapi8.rmscloud.com/guests/{guest_id}?modelType=basic"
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
print(type(guest_records[0]))  # should be dict


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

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
