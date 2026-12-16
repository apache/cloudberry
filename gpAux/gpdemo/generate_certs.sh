#!/bin/sh

# Fail fast: abort on the first failed openssl/cp step instead of continuing
# with an incomplete certificate set.
set -e

csr="server.req"
key="server.key"
cert="server.crt"

# create the csr
openssl req -new -passin pass:password -passout pass:password -text -out $csr 2>&1 <<-EOF
US
Delaware
Wilmington
Apache Software Foundation
Apache Cloudberry
127.0.0.1
dev@cloudberry.apache.org
.
.
EOF

[ -f ${csr} ] && openssl req -text -noout -in ${csr} 2>&1

# create the key
openssl rsa -in privkey.pem -passin pass:password -passout pass:password -out ${key} 2>&1

# create the certificate
openssl x509 -in ${csr} -out ${cert} -req -signkey ${key} -days 1000 2>&1

chmod og-rwx ${key}

mkdir -p certificate/gpfdists

cp server.key certificate/gpfdists/server.key
cp server.crt certificate/gpfdists/server.crt
cp server.key certificate/gpfdists/client.key
cp server.crt certificate/gpfdists/client.crt
cp server.crt certificate/gpfdists/root.crt

rm -f server.* privkey.pem
