FROM gcc:14-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends libssl-dev librdkafka-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY worker.cpp api.cpp ./
RUN g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread worker.cpp -lcrypto -lrdkafka++ -lrdkafka -o worker && \
    g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread api.cpp -lrdkafka++ -lrdkafka -o api

FROM gcc:14-bookworm AS api
RUN apt-get update && apt-get install -y --no-install-recommends librdkafka1 librdkafka++1 libssl3 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/api /app/api
COPY index.html /app/index.html
EXPOSE 5000
CMD ["/app/api"]

FROM gcc:14-bookworm AS worker
RUN apt-get update && apt-get install -y --no-install-recommends librdkafka1 librdkafka++1 libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/worker /app/worker
CMD ["/app/worker"]