import os
import time

# PySpark converts timestamps to the Python process time zone on collect().
# Pin UTC so the tests do not depend on the machine they run on.
os.environ["TZ"] = "UTC"
time.tzset()
