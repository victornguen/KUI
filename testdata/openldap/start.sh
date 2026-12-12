#!/usr/bin/env bash
# Starts OpenLDAP for TestOpenLDAP with a fresh CA (the image's own has expired)
# and the users in seed.ldif, then prints the command to run the test.
# Remove it afterwards with: docker rm -f kui-openldap
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
certs=$(mktemp -d)
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 30 -subj "/CN=KUI test CA" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -keyout "$certs/ldap.key" -out "$certs/ldap.csr" -subj "/CN=localhost" 2>/dev/null
printf "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n" >"$certs/ext.cnf"
openssl x509 -req -in "$certs/ldap.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial \
  -out "$certs/ldap.crt" -days 30 -extfile "$certs/ext.cnf" 2>/dev/null
chmod 644 "$certs"/*

docker run -d --name kui-openldap --hostname localhost -p 10389:389 -p 10637:636 \
  -v "$certs:/container/service/slapd/assets/certs" \
  -e LDAP_TLS_CRT_FILENAME=ldap.crt -e LDAP_TLS_KEY_FILENAME=ldap.key -e LDAP_TLS_CA_CRT_FILENAME=ca.crt \
  -e LDAP_ORGANISATION=Example -e LDAP_DOMAIN=example.org -e LDAP_ADMIN_PASSWORD=admin -e LDAP_TLS_VERIFY_CLIENT=never \
  osixia/openldap:1.5.0 --copy-service >/dev/null
search() { docker exec kui-openldap ldapsearch -x -H ldap://localhost -b dc=example,dc=org -D cn=admin,dc=example,dc=org -w admin -s base >/dev/null 2>&1; }
for _ in $(seq 1 30); do search && break; sleep 2; done
docker exec -i kui-openldap ldapadd -x -H ldap://localhost -D cn=admin,dc=example,dc=org -w admin <"$here/seed.ldif" >/dev/null
echo "KUI_TEST_OPENLDAP_CA=$certs/ca.crt go test -run TestOpenLDAP ."
