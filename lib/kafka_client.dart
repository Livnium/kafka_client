/// Native Dart Kafka client with explicit partitions and offsets.
///
/// This is the stable v1 entry point. The raw [KafkaClient.send] protocol
/// interface and the separate classic-group library remain experimental.
///
/// The core client supports plaintext or validated TLS, optional SASL PLAIN over
/// TLS, uncompressed magic-2 records, and read-uncommitted consumption. Explicit
/// partition subscriptions and manual broker-stored offsets do not join a group.
/// Separate experimental classic-group APIs in `kafka_group.dart` provide
/// assignment, heartbeats, processing acknowledgements and bounded managed
/// rejoin. They do not provide general transparent group recovery or exactly-once
/// processing. SCRAM, compression, idempotent production and transactions are
/// not implemented.
///
/// Start with [KafkaClient], [Broker], and [KafkaRecord]. Always close clients.
/// Advanced callers can import `package:kafka_client/kafka_protocol.dart` for
/// explicit request/response types and low-level sends.
library;

export 'src/kafka_client_base.dart' show KafkaClient;
export 'src/broker/broker.dart' show Broker;
export 'src/codec/record_batch.dart' show KafkaRecord, KafkaRecordHeader;
export 'src/api/request/api0_produce_request.dart' show Record;
export 'src/api/response/api0_produce_response.dart'
    show ProduceResponse, TopicResponse, PartitionResponse;
export 'src/api/response/api1_fetch_response.dart'
    show FetchResponse, FetchTopicResponse, FetchPartitionResponse;
export 'src/list_offsets.dart' show KafkaOffsetPosition;
export 'src/api/response/api2_list_offsets_response.dart'
    show
        ListOffsetsResponse,
        ListOffsetsTopicResponse,
        ListOffsetsPartitionResponse;
export 'src/api/response/api3_metadata_response.dart'
    show MetadataResponse, BrokerMetadata, TopicMetadata, PartitionMetadata;
export 'src/security/security.dart'
    show
        KafkaTlsConfig,
        KafkaTlsClientIdentity,
        KafkaSaslPlain,
        KafkaAuthenticationException;
export 'src/reliability.dart'
    show
        KafkaTlsFetchRecovery,
        KafkaStableOffsetRetry,
        KafkaResourceLimitException,
        KafkaConnectionException,
        KafkaBrokerException,
        KafkaCancelledException,
        KafkaCancellationToken;

export 'src/topic_subscription.dart' show KafkaTopicRecord, KafkaTopicBatch;
export 'src/group_offsets.dart'
    show KafkaCommittedOffset, KafkaOffsetCommitException;
