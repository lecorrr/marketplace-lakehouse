#!/usr/bin/env bash
# Adds to a settings file what the example has and it does not. Empty values become random ones,
# and nothing that is there already is changed.
set -euo pipefail

example=$1
settings=$2

umask 077
touch "$settings"
# A last line without its end would swallow the first one added.
if [[ -s $settings && -n $(tail -c 1 "$settings") ]]; then
    echo >>"$settings"
fi

added=0
while IFS= read -r line; do
    name=${line%%=*}
    if [[ ! $name =~ ^[A-Z][A-Z0-9_]*$ ]] || grep -q "^$name=" "$settings"; then
        continue
    fi
    if [[ $line == "$name=" ]]; then
        line+=$(openssl rand -hex 24)
    fi
    echo "$line" >>"$settings"
    added=$((added + 1))
done <"$example"
echo "$settings: $added settings added"
