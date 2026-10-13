#!/usr/bin/env bash
# Qualify the pinned official inputs before generating SPSC interoperability evidence.
set -euo pipefail

fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd -- "$script_dir/.." && pwd)
manifest="$script_dir/../aeron/ringbuffer/testdata/upstream-manifest.txt"

run_interop=0
if [[ $# == 1 && "$1" == "--run-interop" ]]; then
    run_interop=1
elif [[ $# != 0 ]]; then
    fail "usage: $0 [--run-interop]"
fi

missing=0
for name in AGRONA_SRC AERON_SRC AGRONA_JAR; do
    value=${!name:-}
    if [[ -z "$value" || ! -e "$value" ]]; then
        printf 'FAIL: %s path missing: %s\n' "$name" "${value:-<unset>}" >&2
        missing=1
    fi
done
[[ "$missing" == 0 ]] || exit 1
[[ -d "$AGRONA_SRC" ]] || fail "AGRONA_SRC is not a directory: $AGRONA_SRC"
[[ -d "$AERON_SRC" ]] || fail "AERON_SRC is not a directory: $AERON_SRC"
[[ -f "$AGRONA_JAR" ]] || fail "AGRONA_JAR is not a file: $AGRONA_JAR"
[[ -f "$manifest" ]] || fail "upstream manifest missing: $manifest"
for tool in git java shasum unzip awk sed head; do
    command -v "$tool" >/dev/null || fail "required tool missing: $tool"
done

manifest_value() {
    local key=$1 value
    value=$(awk -v key="$key" '
        index($0, key "=") == 1 { count++; value = substr($0, length(key) + 2) }
        END { if (count != 1 || value == "") exit 1; print value }
    ' "$manifest") || fail "manifest key missing, empty, or duplicated: $key"
    printf '%s' "$value"
}
expect() {
    local label=$1 actual=$2 expected=$3
    [[ "$actual" == "$expected" ]] || fail "$label: expected $expected, got $actual"
    printf 'PASS: %s=%s\n' "$label" "$actual"
}
sha256() { shasum -a 256 "$1" | awk '{print $1}'; }
check_hash() {
    local key=$1 path=$2 expected
    [[ -f "$path" ]] || fail "$key file missing: $path"
    expected=$(manifest_value "$key")
    [[ "$expected" =~ ^[0-9a-f]{64}$ ]] || fail "invalid SHA-256 in manifest: $key"
    expect "$key" "$(sha256 "$path")" "$expected"
}
check_checkout() {
    local prefix=$1 dir=$2 tag=$3 commit actual status
    expect "$prefix.tag" "$(manifest_value "$prefix.tag")" "$tag"
    commit=$(manifest_value "$prefix.commit")
    [[ "$commit" =~ ^[0-9a-f]{40}$ ]] || fail "invalid commit in manifest: $prefix.commit"
    actual=$(git -C "$dir" rev-parse "refs/tags/$tag^{commit}") || fail "$prefix tag missing: $tag"
    expect "$prefix.tag.commit" "$actual" "$commit"
    actual=$(git -C "$dir" rev-parse HEAD) || fail "$prefix checkout has no HEAD"
    expect "$prefix.HEAD" "$actual" "$commit"
    status=$(git -C "$dir" status --porcelain --untracked-files=all) || fail "$prefix status unavailable"
    [[ -z "$status" ]] || fail "$prefix checkout is dirty"
    printf 'PASS: %s.checkout=clean\n' "$prefix"
}

java_version=$(java -version 2>&1) || fail "java -version failed"
java_major=$(printf '%s\n' "$java_version" | sed -n 's/.*version "\([0-9][0-9]*\).*/\1/p' | head -n 1)
expect java.major "$java_major" 21
check_checkout agrona "$AGRONA_SRC" 2.5.0
check_checkout aeron "$AERON_SRC" 1.52.3
for file in OneToOneRingBuffer RingBufferDescriptor RecordDescriptor; do
    check_hash "agrona.source.$file.sha256" "$AGRONA_SRC/agrona/src/main/java/org/agrona/concurrent/ringbuffer/$file.java"
done
for file in aeron_spsc_rb.c aeron_rb.h; do
    check_hash "aeron.source.$file.sha256" "$AERON_SRC/aeron-client/src/main/c/concurrent/$file"
done
check_hash agrona.jar.sha256 "$AGRONA_JAR"
jar_manifest=$(unzip -p "$AGRONA_JAR" META-INF/MANIFEST.MF) || fail "JAR manifest missing or unreadable"
implementation_version=$(printf '%s\n' "$jar_manifest" | awk '
    { sub(/\r$/, "") }
    /^Implementation-Version: / { count++; value = substr($0, 25) }
    END { if (count != 1) exit 1; print value }
') || fail "JAR Implementation-Version missing or duplicated"
expect agrona.jar.implementation-version "$(manifest_value agrona.jar.implementation-version)" 2.5.0
expect agrona.jar.Implementation-Version "$implementation_version" 2.5.0
for class in OneToOneRingBuffer RingBufferDescriptor RecordDescriptor; do
    key="agrona.class.$class.sha256"
    expected=$(manifest_value "$key")
    [[ "$expected" =~ ^[0-9a-f]{64}$ ]] || fail "invalid SHA-256 in manifest: $key"
    actual=$(unzip -p "$AGRONA_JAR" "org/agrona/concurrent/ringbuffer/$class.class" | shasum -a 256 | awk '{print $1}') || fail "JAR class missing or unreadable: $class"
    expect "$key" "$actual" "$expected"
done
printf 'PASS: SPSC upstream inputs qualified\n'

if [[ "$run_interop" == 1 ]]; then
    for tool in javac go; do
        command -v "$tool" >/dev/null || fail "required interoperability tool missing: $tool"
    done
    (
        cd "$repo_root"
        go test -tags=aeron ./aeron/ringbuffer \
            -run '^TestOneToOne(JavaDescriptor|JavaProducerGoConsumer|GoProducerJavaConsumer)$' \
            -count=1 -timeout=10m
    ) || fail "live Java/Go SPSC interoperability gate failed"
    printf 'PASS: live Java/Go SPSC interoperability gate\n'
fi
