import os
import time

# PySpark convierte los timestamps a la zona del proceso de Python al hacer collect().
# Fijamos UTC para que las pruebas no dependan de la máquina donde corren.
os.environ["TZ"] = "UTC"
time.tzset()
