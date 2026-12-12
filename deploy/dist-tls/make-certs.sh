#!/bin/sh
# Certificates for the two TLS surfaces of a Flezha cluster: Erlang distribution
# over mutual TLS (the options file beside this script, dist_tls.conf), and the
# QUIC runner transport. Each surface has an authority of its own: two
# authorities, never one. A certificate the distribution authority signs joins
# the cluster with the cookie, so a runner must never hold one, and the
# controller warns at boot when its distribution trusts the runner authority.
#
#   make-certs.sh ca <dir>
#     Creates an authority, <dir>/ca.pem and <dir>/ca.key, named after <dir>,
#     and refuses to overwrite one. Make one directory for distribution and
#     another for runners. Keep ca.key off the controllers.
#
#   make-certs.sh node <dir> <name> [--dns NAME]... [--ip ADDR]...
#     Creates <dir>/<name>/ holding node.pem, node.key and a copy of ca.pem.
#     The certificate carries serverAuth and clientAuth, and the names given in
#     its subject alternative name. For distribution, these are the three files
#     dist_tls.conf reads from /etc/flezha/dist/, and the names must include the
#     host part of the node's name (flezha@<host>). For the runner transport, it
#     is the controller's QUIC server certificate: a runner checks it against the
#     name or address it dialled, so the names must include every one a runner's
#     FLEZHA_QUIC_ADDRESSES uses.
#
#   make-certs.sh client <dir> <name> [--namespace NS]
#     Creates <dir>/<name>/ holding client.pem, client.key and a copy of ca.pem,
#     a runner's client certificate for FLEZHA_QUIC_CLIENT_CERT and
#     FLEZHA_QUIC_CLIENT_KEY. With --namespace it names the namespace NS, which a
#     controller enforcing namespaces admits the runner to without a credential.
#
# Every file is written readable by its owner only. DAYS sets the validity in
# days (default 825).
set -eu

umask 077
days=${DAYS:-825}

usage() {
  echo "usage: $0 ca <dir>" >&2
  echo "       $0 node <dir> <name> [--dns NAME]... [--ip ADDR]..." >&2
  echo "       $0 client <dir> <name> [--namespace NS]" >&2
  exit 2
}

die() {
  echo "make-certs.sh: $*" >&2
  exit 1
}

new_key() {
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1" 2>/dev/null
}

make_ca() {
  dir=$1
  if [ -e "$dir/ca.key" ] || [ -e "$dir/ca.pem" ]; then
    die "$dir already holds an authority; refusing to overwrite it"
  fi
  mkdir -p "$dir"
  new_key "$dir/ca.key"
  openssl req -x509 -new -key "$dir/ca.key" -sha256 -days "$days" \
    -subj "/CN=Flezha $(basename "$dir") CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -out "$dir/ca.pem"
}

# Sign <dir>/<name>/<stem>.pem for a fresh key, under the authority in <dir>,
# with the extensions read from standard input, and copy the authority beside it.
issue() {
  dir=$1
  name=$2
  stem=$3
  if [ ! -f "$dir/ca.key" ] || [ ! -f "$dir/ca.pem" ]; then
    die "no authority in $dir; run: $0 ca $dir"
  fi
  case $name in
    '' | */* | .*) die "a name is one path segment, not '$name'" ;;
  esac

  out="$dir/$name"
  [ ! -e "$out" ] || die "$out exists; refusing to overwrite it"
  mkdir -p "$out"
  new_key "$out/$stem.key"
  cat >"$out/.ext"
  openssl req -new -key "$out/$stem.key" -subj "/CN=$name" |
    openssl x509 -req -CA "$dir/ca.pem" -CAkey "$dir/ca.key" \
      -set_serial "0x$(openssl rand -hex 16)" -sha256 -days "$days" \
      -extfile "$out/.ext" -out "$out/$stem.pem" 2>/dev/null
  rm -f "$out/.ext"
  cp "$dir/ca.pem" "$out/ca.pem"
}

make_node() {
  dir=$1
  name=$2
  shift 2

  san=""
  while [ $# -gt 0 ]; do
    [ $# -ge 2 ] || usage
    case $1 in
      --dns) san="$san,DNS:$2" ;;
      --ip) san="$san,IP:$2" ;;
      *) usage ;;
    esac
    shift 2
  done
  [ -n "$san" ] || die "name the node's host with --dns or --ip"

  printf '%s\n' \
    "basicConstraints=critical,CA:FALSE" \
    "keyUsage=critical,digitalSignature" \
    "extendedKeyUsage=serverAuth,clientAuth" \
    "subjectAltName=${san#,}" | issue "$dir" "$name" node
}

make_client() {
  dir=$1
  name=$2
  shift 2

  namespace=""
  while [ $# -gt 0 ]; do
    [ $# -ge 2 ] || usage
    case $1 in
      --namespace) namespace=$2 ;;
      *) usage ;;
    esac
    shift 2
  done
  case $namespace in
    *[!A-Za-z0-9_-]*) die "a namespace is letters, digits, '_' and '-', not '$namespace'" ;;
  esac

  {
    printf '%s\n' \
      "basicConstraints=critical,CA:FALSE" \
      "keyUsage=critical,digitalSignature" \
      "extendedKeyUsage=clientAuth"
    [ -z "$namespace" ] ||
      printf '%s\n' "subjectAltName=URI:spiffe://flezha/ns/$namespace/runner/$name"
  } | issue "$dir" "$name" client
}

[ $# -ge 2 ] || usage
case $1 in
  ca) [ $# -eq 2 ] || usage; make_ca "$2" ;;
  node) [ $# -ge 3 ] || usage; shift; make_node "$@" ;;
  client) [ $# -ge 3 ] || usage; shift; make_client "$@" ;;
  *) usage ;;
esac
