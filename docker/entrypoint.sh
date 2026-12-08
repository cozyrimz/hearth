#!/bin/sh
set -eu
data="${HEARTH_DATA:-/data}"
mkdir -p "$data"
chown hearth:hearth "$data"
exec setpriv --reuid=hearth --regid=hearth --init-groups --inh-caps=-all hearthbeat
