# Spark Final Project

Final project for the Naya Data Engineering Spark section, built with Spark + Kafka.
Everything runs in Docker. The project folder is mounted into the dev_env container, so you write the code in VS Code on Windows and run it inside the container. Whatever the scripts save under data/ shows up back in the Windows folder.

## Project Structure

- docker-compose.yaml - all the services (Kafka, Zookeeper, Kafdrop, MariaDB, Hive metastore and the dev_env)
- pipeline/ - the Python scripts
- data/ - where the output parquet files go

## How to run it

### 1. Start Docker

From the project folder in Terminal Run:

"docker compose up"

You can run "docker compose ps" to make sure everything is up.

### 2. Get into the dev_env

From the project folder in Terminal Run:

"docker exec -it dev_env bash"

"cd /home/developer/spark_final_project"


### 3. Install pandas

pyspark and kafka-python already come with the image, but pandas doesn't, so in dev_env run:

"python3 -m pip install pandas"

You only have to do this once, unless the container gets deleted (e.g. after "docker compose down"). Then you need to install it again.

### 4. Run the scripts

The order matters, because each script uses what the previous one created, in dev_env run:

1. "python3 pipeline/ModelCreation.py"   # car models + car colors -> data/dims

2. "python3 pipeline/CarsGenerator.py"   # cars -> data/dims/cars

3. "python3 pipeline/DataGenerator.py"   # sends car events to Kafka, Ctrl+C to stop

Useful:
- Kafdrop (to see the Kafka messages): http://localhost:9003
- Spark UI: http://localhost:4040
- Jupyter, if you'd rather work in notebooks: http://localhost:8888

### 5. When you're done

"exit" gets out of the dev_env container, then:

"docker compose stop"

Next time it's just "docker compose start" and then step 2 again. "docker compose down" wil delete the containers.
