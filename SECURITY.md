# Security

Please report vulnerabilities privately, through "Report a vulnerability" on the repository's
Security tab.

## Running it safely

* **Encrypt and authenticate.** Set `security.protocol: SASL_SSL` under `kafka.properties`. TLS 1.2
  is the minimum. Turning off certificate or host name verification works but logs a warning.
* **Keep secrets out of the file.** Write `${env:NAME}` in a value to read it from the environment.
  Values of secret properties never appear in logs or error messages.
* **Give cesium an account of its own**, with only these permissions:

  | Resource | Operations |
  |---|---|
  | source topic | Read, Describe, DescribeConfigs |
  | tracker topic | Read, Write, Describe, DescribeConfigs |
  | destination and dead-letter topic | Write, Describe, DescribeConfigs |
  | groups `cesium.<application-id>.ingest` and `.dispatch` | Read, Describe |
  | transactional ids with the prefix `cesium.<application-id>.` | Write, Describe |
  | cluster | Describe, DescribeConfigs, and Create if cesium is to create the tracker topic |

* **Let nobody else write to the tracker topic.** Whoever can, can make cesium lose or repeat
  records. Set `route.tracker.acl-principal` and `startup-checks.tracker-acl: FAIL` to have this
  checked at startup and every five minutes.
* **Let nobody else use the transactional ids.** Whoever can, can stop cesium at will.
* **Restrict port 8081.** Health and metrics have no authentication. Set
  `observability.bind-address: 127.0.0.1`, or use a network policy.
* **Do not use the `FAIL` policies for headers** if you do not trust the producers. A single bad
  record would stop the pipeline until someone steps in.

## How the code is protected

* `unsafe` code is denied everywhere except in `src/kafka`, the layer over librdkafka, where each use
  states why it is sound.
* The image contains the binary, glibc, OpenSSL and CA certificates. It has no shell or package
  manager and runs as an unprivileged user. It also works with a read-only root file system.
* Record content is untrusted. Headers and tracker records are parsed with bounds, and anything a
  producer controls is escaped and shortened before it is logged.
* The HTTP server answers GET requests for four paths. Request size, duration and the number of
  connections are limited.
* librdkafka cannot be made to load plug-ins or run commands from the configuration.
* Dependencies are locked, few, and checked against the RustSec database every week.
