# Pinned SPSC upstream evidence

`upstream-manifest.txt` freezes official Agrona 2.5.0 and Aeron 1.52.3 tag
commits, the five reference source files, the official Maven Central Agrona JAR,
its `Implementation-Version`, and its three ring-buffer classes. Agrona is the
primary behavior and layout reference; the Aeron C files are a second reference.
This qualification is a prerequisite for later Java interoperability tests; it
does not itself prove concurrent Java/Go interoperability. Pass
`--run-interop` to add that live, bidirectional gate after the pinned inputs
have passed every identity check.

## Obtain and qualify the inputs

Use new directories outside this repository. Do not use an existing development
checkout or a locally built JAR as evidence.

```bash
export AGRONA_SRC="$PWD/agrona-2.5.0"
export AERON_SRC="$PWD/aeron-1.52.3"
export AGRONA_JAR="$PWD/agrona-2.5.0.jar"
git clone --depth 1 --branch 2.5.0 https://github.com/aeron-io/agrona.git "$AGRONA_SRC"
git clone --depth 1 --branch 1.52.3 https://github.com/aeron-io/aeron.git "$AERON_SRC"
curl --fail --location --output "$AGRONA_JAR" \
  https://repo.maven.apache.org/maven2/org/agrona/agrona/2.5.0/agrona-2.5.0.jar
chmod -R a-w "$AGRONA_SRC" "$AERON_SRC"
chmod a-w "$AGRONA_JAR"
```

From the aeron-go repository, with Java 21 on `PATH`, run:

```bash
./scripts/verify-spsc-upstream.sh
```

On Homebrew macOS, Java 21 can be selected with
`PATH=/opt/homebrew/opt/openjdk@21/bin:$PATH`. The verifier also requires Bash,
Git, `shasum`, `unzip`, `awk`, `sed`, and `head`. It reads only the provided inputs
and never downloads, builds, skips a check, or searches for replacements.
Missing paths, dirty checkouts (tracked or non-ignored untracked changes),
missing or mismatched tag/HEAD commits, mismatched source/JAR/class hashes,
missing or mismatched JAR version, and a Java major version other than 21 all
fail with a nonzero exit status. Each successful check prints its pinned value.

The known dirty older checkout at `/Users/alphawu/work/cc/aeron` and matching
sibling build artifacts must never be used as reference inputs.

The minimal fail-closed check is:

```bash
AGRONA_SRC=/nonexistent AERON_SRC=/nonexistent AGRONA_JAR=/nonexistent \
  ./scripts/verify-spsc-upstream.sh
```

It must report all three missing paths and exit nonzero.

## Reproduce the frozen identities

The manifest records the generation date and commands. The source hashes use raw
file bytes; class hashes use the uncompressed ZIP entry bytes, not a local Java
compilation. These commands print the evidence for comparison with the manifest:

```bash
date -u +%Y-%m-%dT%H:%M:%SZ
git -C "$AGRONA_SRC" rev-parse 'refs/tags/2.5.0^{commit}'
git -C "$AERON_SRC" rev-parse 'refs/tags/1.52.3^{commit}'
for file in OneToOneRingBuffer RingBufferDescriptor RecordDescriptor; do
  shasum -a 256 "$AGRONA_SRC/agrona/src/main/java/org/agrona/concurrent/ringbuffer/$file.java"
done
for file in aeron_spsc_rb.c aeron_rb.h; do
  shasum -a 256 "$AERON_SRC/aeron-client/src/main/c/concurrent/$file"
done
shasum -a 256 "$AGRONA_JAR"
unzip -p "$AGRONA_JAR" META-INF/MANIFEST.MF
for class in OneToOneRingBuffer RingBufferDescriptor RecordDescriptor; do
  unzip -p "$AGRONA_JAR" "org/agrona/concurrent/ringbuffer/$class.class" | shasum -a 256
done
```

Version upgrades require a separate semantic and layout review before changing
this manifest. Later interoperability tests must qualify these exact inputs
before using a shared mmap file for concurrent Java producer/Go consumer and Go
producer/Java consumer runs.

## Run the live Java/Go interoperability gate

With the same three pinned environment variables and Java 21 on `PATH`, run:

```bash
./scripts/verify-spsc-upstream.sh --run-interop
```

The verifier checks the source checkouts, JAR and class identities before it
invokes any interoperability test. It then compiles
`OneToOneRingBufferInterop.java` with only the verified Agrona JAR on the
classpath and runs both live directions through one shared mmap file per test.
The ring occupies its exact Agrona length; an aligned, separate 4 KiB control
page carries only test identity, attach, initial-full release, completion and
coverage flags. Ring messages never pass through the control page.

Each direction transfers 3,100,000 deterministic variable-length operations,
including more than 3,000,000 delivered payloads after deterministic aborts,
and proves ordinary writes, exact-end, padding/wrap, claim/commit, claim/abort,
and full-to-recovery behavior. Consumers verify sequence, checksum and every
payload byte, then both sides verify final head/tail, correlation counter and
heartbeat. The attach barrier requires both languages to validate the mapping
identity before either producer writes a record.

The test file has the `aeron` build tag. An ordinary `go test ./...` therefore
does not require Java or the Agrona JAR. A direct tagged test may skip when its
optional inputs are absent, following the repository's integration-test
convention; a skipped test is never a qualification result because the script
first validates every required path and tool and fails closed.
