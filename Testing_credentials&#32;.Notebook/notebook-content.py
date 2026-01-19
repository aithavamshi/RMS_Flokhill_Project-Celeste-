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
    "clientId": 11281,                                                      
    "clientPassword": "6k!Dp$N4",         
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

# **Area**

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
df.write.mode("overwrite").saveAsTable("rms_tstcred_areas") 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
