#!/bin/sh
# Splits a Spring Boot jar into what Docker stores as separate layers: layers.sh <jar> <new directory>.
# The script is the same in every Spring demo, and so are its fixed timestamps: the same libraries make the same
# layer, which Docker then keeps once for all their images.
set -eu
out=$2
java -Djarmode=tools -jar "$1" extract --destination "$out" --application-filename app.jar
mkdir "$out/common" "$out/kotlin" "$out/own"
for jar in "$out"/lib/*.jar; do
  case ${jar##*/} in
    kotlin-* | jackson-module-kotlin-* | annotations-*) mv "$jar" "$out/kotlin/" ;;
    messaging-*) mv "$jar" "$out/own/" ;;
    *) mv "$jar" "$out/common/" ;;
  esac
done
rmdir "$out/lib"
find "$out" -exec touch -h -d @0 {} +
