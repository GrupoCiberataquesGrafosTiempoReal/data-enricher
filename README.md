# data-enricher

This program reads messages from a specific topic from an Apache Kafka broker, calls an ML inference web service to enrich the information and publishes new messages to a different Kafka topic.

## Environmental variables

This are the environmental variables used by the program:

```sh
KAFKA_BROKERS=<ip:port>                 # Ex.: localhost:9092
KAFKA_IN_TOPIC=<name>                   # Ex.: topic.one
KAFKA_OUT_TOPIC=<name>                  # Ex.: topic.two
BATCH_SIZE=<numer>                      # Ex.: 10 (Number of messages per batch)
BATCH_TIMEOUT=<number>                  # Ex.: 1000 (Number of miliseconds to wait to process a incomplet batches)
API_URL=<protocol://ip:port/endpoint>   # Ex.: http://localhost:8080/classify
```

## Run with Cargo

The program is compiled and executed using `cargo`. You can set up all needed tools following these instructions: https://rust-lang.org/tools/install/.

> It is necessary to install `cmake` to compile the project locally.

Compile the program:

```sh
cargo compile
```

Create an environment variables file named `.env` with the required variables.

Run the program:
```sh
cargo run
```

## Run with Docker

Contaner is build and executed with Docker. You can follow these instructions to set up Docker: https://docs.docker.com/engine/install/.

Build the image:

```sh
docker build --no-cache -t data-enricher .
```

Create an environment variables file named `.env` with the required variables.

Run the container:

```sh
docker run \
    --network host \
    --env-file .env \
    --rm data-enricher
```