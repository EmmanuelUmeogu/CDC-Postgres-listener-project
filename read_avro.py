from fastavro import reader
import sys

# Path to your Avro file
p = "artifacts/cdc/public.users.event-1.avro"

# Open and read the file
with open(p, "rb") as f:
    r = reader(f)
    for rec in r:
        print(rec)
