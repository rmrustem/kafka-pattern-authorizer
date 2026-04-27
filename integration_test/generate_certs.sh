#!/bin/bash

set -e

cd "$(dirname "$0")"/certs
rm -f *

# Create CA
openssl req -new -x509 -keyout ca.key -out ca.crt -days 365 -subj '/CN=ca.local' -passin pass:confluent -passout pass:confluent

# Function to generate a cert
generate_cert() {
    local NAME=$1
    local CN=$2

    # Create private key (unencrypted for simplicity in tests)
    openssl genrsa -out $NAME.key 2048

    # Create CSR
    openssl req -new -key $NAME.key -out $NAME.csr -subj "/CN=$CN"

    # Sign with CA
    openssl x509 -req -in $NAME.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out $NAME.crt -days 365 -passin pass:confluent

    # Create full keystore for Kafka
    cat $NAME.key $NAME.crt > $NAME.keystore.pem
}

generate_cert broker "kafka"
generate_cert client_all "*"
generate_cert client_spec "aaa@ggg|bbb"

echo "Certificates generated successfully."
