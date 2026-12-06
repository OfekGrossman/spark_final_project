# Spark Final Project

Final project for the Naya Data Engineering Spark section, built with Spark + Kafka.

Everything runs in Docker. The project folder is mounted into the `dev_env` container, so you write the code in VS Code on Windows and run it inside the container. Whatever the scripts save under `data/` shows up back in the Windows folder.

## Project Structure

- `docker-compose.yaml` - all the services (Kafka, Zookeeper, Kafdrop, MariaDB, Hive metastore and the dev_env)
- `pipeline/` - the Python/PySpark scripts
- `data/` - where the output parquet files go

## How to run it

### 1. Start Docker

From the project folder in PowerShell:

```powershell
docker compose up -d
```

You can run `docker compose ps` to make sure everything is up.

### 2. Get into the dev_env

```powershell
docker exec -it dev_env bash
cd /home/developer/spark_final_project
```

### 3. Install pandas

pyspark and kafka-python already come with the image, but pandas doesn't, so:

```bash
python3 -m pip install pandas
```

You only have to do this once, unless the container gets deleted (e.g. after `docker compose down`). Then you need to install it again.

### 4. Run the scripts

The order matters, because each script uses what the previous one created:

```bash
python3 pipeline/ModelCreation.py   # car models + car colors -> data/dims
python3 pipeline/CarsGenerator.py   # cars -> data/dims/cars
python3 pipeline/DataGenerator.py   # sends car events to Kafka, Ctrl+C to stop
```

Useful:
- Kafdrop (to see the Kafka messages): http://localhost:9003
- Spark UI: http://localhost:4040
- Jupyter, if you'd rather work in notebooks: http://localhost:8888

### 5. When you're done

`exit` gets out of the dev_env container, then:

```powershell
docker compose stop
```

Next time it's just `docker compose start` and then step 2 again.`docker compose down` wil delet the containers.

## Things to remember

- Inside the container, use Linux paths like `/home/developer/spark_final_project/data/...`. The Windows `C:\...` paths won't work in there.
- Kafka is at `course-kafka:9092` (not localhost) and the Hive metastore is at `thrift://hive-metastore:9083`.
- If you change `docker-compose.yaml`, Just run `docker compose up -d` again and it recreates only what changed.
