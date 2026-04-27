import pytest
import time
from confluent_kafka import Producer, Consumer, KafkaError

BROKER_URL = "127.0.0.1:9092"

def get_producer(cert_name):
    conf = {
        'bootstrap.servers': BROKER_URL,
        'security.protocol': 'SSL',
        'ssl.ca.location': 'certs/ca.crt',
        'ssl.certificate.location': f'certs/{cert_name}.crt',
        'ssl.key.location': f'certs/{cert_name}.key',
        'ssl.endpoint.identification.algorithm': 'none'
    }
    return Producer(conf)

def get_consumer(cert_name, group_id):
    conf = {
        'bootstrap.servers': BROKER_URL,
        'security.protocol': 'SSL',
        'ssl.ca.location': 'certs/ca.crt',
        'ssl.certificate.location': f'certs/{cert_name}.crt',
        'ssl.key.location': f'certs/{cert_name}.key',
        'ssl.endpoint.identification.algorithm': 'none',
        'group.id': group_id,
        'auto.offset.reset': 'earliest',
        'session.timeout.ms': 6000
    }
    return Consumer(conf)

def test_asterisk_can_produce_to_aaa():
    producer = get_producer("client_all")

    err_out = []
    def delivery_callback(err, msg):
        if err:
            err_out.append(err)

    producer.produce("aaa", value=b"test_msg", callback=delivery_callback)
    unsent = producer.flush(timeout=10)
    assert unsent == 0, "Failed to send message"

    assert len(err_out) == 0, f"Expected success but got error: {err_out[0]}"

def test_spec_can_produce_to_bbb():
    producer = get_producer("client_spec")

    err_out = []
    def delivery_callback(err, msg):
        if err:
            err_out.append(err)

    producer.produce("bbb", value=b"test_msg_bbb", callback=delivery_callback)
    unsent = producer.flush(timeout=10)
    assert unsent == 0, "Failed to send message"

    assert len(err_out) == 0, f"Expected success but got error: {err_out[0]}"

def test_spec_cannot_produce_to_aaa():
    producer = get_producer("client_spec")

    err_out = []
    def delivery_callback(err, msg):
        if err:
            err_out.append(err)

    producer.produce("aaa", value=b"test_msg_fail", callback=delivery_callback)
    unsent = producer.flush(timeout=10)
    assert unsent == 0, "Failed to send message (hung)"

    assert len(err_out) == 1, "Expected authorization error but got success"
    assert err_out[0].code() == KafkaError.TOPIC_AUTHORIZATION_FAILED

def test_spec_can_consume_from_aaa():
    time.sleep(1)

    consumer = get_consumer("client_spec", "ggg")
    consumer.subscribe(["aaa"])

    messages_found = False
    for _ in range(60): # Wait up to 30 seconds
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            if msg.error().code() == KafkaError.TOPIC_AUTHORIZATION_FAILED or msg.error().code() == KafkaError.GROUP_AUTHORIZATION_FAILED:
                pytest.fail(f"Authorization error while consuming: {msg.error()}")
            continue

        print(f"Consumed message: {msg.value()}")
        messages_found = True
        break

    consumer.close()
    assert messages_found, "Consumer should be able to consume from aaa"
