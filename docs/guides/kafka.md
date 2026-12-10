# Kafka connectors and the Iggy profile

The [connector runtime](connectors/kafka.md) can connect external Kafka topics to Loams streams. Configure your Kafka broker in the connector instance file.

The optional `iggy` profile starts the official Apache Iggy server. It speaks the Iggy protocol on the Compose network, with no published port. Set `IGGY_PASSWORD` in `deploy/release/.env` before starting the service. See [Release Compose](../../deploy/release/README.md) for configuration and private deployment.

For the Kafka gateway in the earlier preview, see the [0.1.4 release guide](https://github.com/ostrium-labs/loams/blob/v0.1.4/docs/release/preview.md).
