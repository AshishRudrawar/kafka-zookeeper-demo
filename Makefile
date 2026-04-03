docker-up:
	docker compose up -d

docker-down:
	docker compose down

build:
	./gradlew clean build

run-producer:
	./gradlew runProducer

run-consumer:
	./gradlew runConsumer

run-demo:
	./gradlew runDemo

test:
	./gradlew test
