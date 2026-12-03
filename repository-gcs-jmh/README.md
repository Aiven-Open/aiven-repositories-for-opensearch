# repository-gcs benchmarks

JMH benchmarks for the encryption format v2 write and read paths, profiled with async-profiler.

| Benchmark | What it measures |
|---|---|
| `WriteFormatV2Benchmark.writeBlob` | format v2 write; the memory backend discards the written bytes |
| `ReadFormatV2Benchmark.readBlob` | format v2 read, with and without `repository_metadata.json` |
| `ReadFormatV1Benchmark.readBlob` | version 1 blobs read with format v2 enabled |
| `ReadRangeFormatV2Benchmark.readBlobRange` | format v2 range read of a 16 MiB blob |
| `ReadRangeFormatV1Benchmark.readBlobRange` | version 1 range read of a 16 MiB blob with format v2 enabled |

Range reads take `rangeSize` (4kb, 64kb, 1mb, 3mb) and `rangePosition`: `frameStart` reads whole 1 MiB frames,

## RSA keys

```bash
mkdir -p -m 700 ~/.config/aiven-jmh && cd ~/.config/aiven-jmh
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out private.pem
openssl pkey -in private.pem -pubout -out public.pem
chmod 600 private.pem
```

## Run

```bash
# all benchmarks, in-memory storage
./gradlew :repository-gcs-jmh:jmh

# one benchmark, one blob size, short iterations
./gradlew :repository-gcs-jmh:jmh -PjmhInclude=ReadFormatV1Benchmark -PjmhBlobSize=4mb -PjmhShort

# parameters, comma separated
./gradlew :repository-gcs-jmh:jmh -PjmhBlobSize=64kb,64mb -PjmhPayload=random,text -PjmhThreads=4
./gradlew :repository-gcs-jmh:jmh -PjmhInclude=ReadRange -PjmhRangeSize=4kb,1mb -PjmhRangePosition=acrossFrames

# concurrency sweep
for t in 1 4 16; do ./gradlew :repository-gcs-jmh:jmh -PjmhThreads=$t; done
```

## G1 region size

G1 treats arrays over half a region as humongous. 
The default is a 4 GB heap (`-PjmhHeap`) with 4 MiB regions.

| Plan memory | Heap | G1 region |
|---|---|---|
| 16 GB | 8 GB | 4m |
| 32 GB | 16 GB | 8m |
| 64 GB and more | 31 GB | 16m |

Use 2m only to make every 1 MiB frame humongous on purpose. One region size per run:

```bash
for r in 2m 4m 16m; do ./gradlew :repository-gcs-jmh:jmh -PjmhG1RegionSize=$r; done
```

## Real GCS bucket

Credentials come from `gcloud auth application-default login` or `-PgcsCredentialsPath=/path/to/key.json`.

```bash
gcloud auth application-default login

./gradlew :repository-gcs-jmh:jmh -PjmhBackend=gcs \
    -PgcsBucketName=<bucket> -PgcsBasePath=local-crypto-test/jmh

# delete everything under gcsBasePath, refuses without the jmh-benchmark-data marker
./gradlew :repository-gcs-jmh:jmhCleanGcs -PgcsBucketName=<bucket> -PgcsBasePath=local-crypto-test/jmh
```

Each trial writes under `<gcsBasePath>/<yyyyMMdd-HHmmss>-<id>/` and deletes it at the end.

## GCP runner

`jmhRunnerCreate` creates a GCE machine that only this machine can reach over SSH. `jmhRemote` runs the benchmarks
there as the systemd unit `aiven-jmh-<run id>`, which keeps going after SSH disconnects. It refuses to start while another run is active.

### Environment

The build needs Java 21. `KEY` must be a service account key that can write to the bucket.

```bash
sdk use java 21.0.13.1+2-tem
gcloud auth login
```

`aiven_jmh_env` takes the key and the bucket from an Aiven test node. It reads the node's `opensearch.keystore` with
`avn-test` on the `xdev43` dev VM, writes the GCS key to `~/.config/aiven-jmh/gcs-credentials.json`, lists the bucket
with it and exports `BUCKET`, `GCS_BUCKET`, `KEY`, `GCP_PROJECT` (`ohmu-pgaas` unless set) and `ZONE`.

```bash
source repository-gcs-jmh/src/jmh/remote/aiven-jmh-env.zsh
aiven_jmh_env <node id>
```

Without a test node, set the variables by hand:

```bash
export GCP_PROJECT=<project for the machine>
export BUCKET=<bucket>
export KEY=$HOME/.config/aiven-jmh/gcs-credentials.json
```

Check the key. The first command prints `service_account`, the last one prints the bucket location.

```bash
jq -r .type "$KEY"
CLOUDSDK_CONFIG=$HOME/.config/aiven-jmh/gcloud gcloud auth activate-service-account --key-file="$KEY"
CLOUDSDK_CONFIG=$HOME/.config/aiven-jmh/gcloud gcloud storage buckets describe "gs://$BUCKET" --format='value(location)'
```

Put the machine in a zone of that region, `aiven_jmh_env` takes the first one. Check that the zone has the machine type:

```bash
export ZONE=europe-west10-a
gcloud compute machine-types list --project=$GCP_PROJECT --zones=$ZONE --filter="name=n2d-standard-4" --format="value(name)"
```

### Machine

`jmhRunnerCreate` prints the machine address. Don't store it in `HOST`, zsh uses that variable for the local host name.

```bash
./gradlew :repository-gcs-jmh:jmhRunnerCreate -PgcpProject=$GCP_PROJECT -PrunnerZone=$ZONE
export RUNNER_HOST=<address>

RUNNER_SSH=(ssh -i ~/.config/aiven-jmh/runner-key -o IdentitiesOnly=yes \
    -o UserKnownHostsFile=$HOME/.config/aiven-jmh/known_hosts jmh@$RUNNER_HOST)
"${RUNNER_SSH[@]}" 'sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq rsync'

wait_idle() {
    "${RUNNER_SSH[@]}" 'while [ -n "$(systemctl list-units --no-legend --plain --state=active,activating "aiven-jmh-*.service")" ]; do sleep 30; done'
}
```

### Run

A short run of every benchmark first, then the read benchmarks, then writes for each G1 region size.

```bash
./gradlew :repository-gcs-jmh:jmhRemote -PrunnerHost=$RUNNER_HOST -PjmhShort \
    -PjmhBackend=gcs -PjmhBlobSize=64kb -PjmhRangeSize=64kb \
    -PgcsBucketName=$BUCKET -PgcsBasePath=jmh -PgcsCredentialsPath=$KEY
wait_idle

./gradlew :repository-gcs-jmh:jmhRemote -PrunnerHost=$RUNNER_HOST -PjmhInclude='Read.*Benchmark' \
    -PjmhBackend=memory,gcs -PgcsBucketName=$BUCKET -PgcsBasePath=jmh -PgcsCredentialsPath=$KEY
wait_idle

for r in 2m 4m 16m; do
    ./gradlew :repository-gcs-jmh:jmhRemote -PrunnerHost=$RUNNER_HOST -PjmhInclude=WriteFormatV2Benchmark \
        -PjmhG1RegionSize=$r -PjmhBackend=memory,gcs \
        -PgcsBucketName=$BUCKET -PgcsBasePath=jmh -PgcsCredentialsPath=$KEY
    wait_idle
done
```

Follow the latest run:

```bash
"${RUNNER_SSH[@]}" 'tail -f aiven-jmh/runs/$(ls -1 aiven-jmh/runs | tail -n 1)/jmh.log'
```

### Fetch and clean up

`jmhRemoteFetch` copies the latest run, or `-PrunnerRun`, and works while the run is still going.

```bash
for id in $("${RUNNER_SSH[@]}" 'ls -1 aiven-jmh/runs'); do
    ./gradlew :repository-gcs-jmh:jmhRemoteFetch -PrunnerHost=$RUNNER_HOST -PrunnerRun=$id
done
./gradlew :repository-gcs-jmh:jmhHeatmaps

./gradlew :repository-gcs-jmh:jmhRemoteStop -PrunnerHost=$RUNNER_HOST
./gradlew :repository-gcs-jmh:jmhCleanGcs -PgcsBucketName=$BUCKET -PgcsBasePath=jmh -PgcsCredentialsPath=$KEY
./gradlew :repository-gcs-jmh:jmhRunnerDelete -PgcpProject=$GCP_PROJECT -PrunnerZone=$ZONE
```

### Switches

| Switch | Default |
|---|---|
| `-PgcpProject` | gcloud configuration |
| `-PrunnerName`, `-PrunnerZone` | `aiven-jmh-<user name>`, `europe-west1-c` |
| `-PrunnerMachineType` | `n2d-standard-4`. Arm `c4a-*` and `t2a-*` get the arm64 image |
| `-PrunnerSshSource` | this machine's public address, `/32` |

The runner downloads Java 21 to `~/aiven-jmh/jdk` on the first run. Any Linux machine with passwordless sudo and
`rsync` works as a runner:

| Switch | Default |
|---|---|
| `-PrunnerHost` | required |
| `-PrunnerUser`, `-PrunnerSshKey`, `-PrunnerPort` | `jmh`, `~/.config/aiven-jmh/runner-key`, `22` |
| `-PrunnerCpus`, `-PrunnerMemory` | unit `AllowedCPUs` and `MemoryMax`, for example `0-3` and `16G` |
| `-PrunnerRun` | latest run, for fetch and stop |

The fetched run is in `build/jmh-remote/runs/<run id>/`:

| Path | Content |
|---|---|
| `results/`, `jmh.log`, `status` | JMH results, output and exit status |
| `async/<benchmark>/jfr-cpu.jfr` | cpu, wall, alloc and lock samples |
| `gc/gc-<pid>.log` | GC log with humongous allocations, one per fork |
| `metrics/system.txt` | kernel, CPU, memory, MGLRU, transparent huge pages, GCE machine type, Java version |
| `metrics/trials.log` | trial start and end times with parameters, in epoch milliseconds |
| `metrics/*.log` | samples every second of `/proc/{stat,vmstat,meminfo,net/dev}`, `/proc/pressure/*` and the unit cgroup's memory, cpu and io files; `/sys/kernel/debug/lru_gen` every 10 seconds |

Each sample starts with `# <epoch seconds>`.

## Profiles

```bash
./gradlew :repository-gcs-jmh:jmhHeatmaps
```

| Output | Path |
|---|---|
| JMH results | `build/results/jmh/results-g1-<region size>-threads-<threads>.json` |
| JFR recordings | `build/reports/jmh/async/<benchmark>/jfr-cpu.jfr` |
| Heatmaps | `build/reports/jmh/async/<benchmark>/heatmap-{cpu,wall,alloc,lock}.html` |

Recordings hold cpu, alloc and lock samples, plus wall clock on Linux.
Another async-profiler build: `-PasyncProfilerLib=/path/to/libasyncProfiler.so`.

## Run the jar directly

```bash
./gradlew :repository-gcs-jmh:jmhJar
BC_FIPS=$(find ~/.gradle/caches -name 'bc-fips-2.1.2.jar' | head -1)
JMH_JAR=$(ls repository-gcs-jmh/build/libs/repository-gcs-jmh-*-jmh.jar)
java -cp "$BC_FIPS:$JMH_JAR" org.openjdk.jmh.Main -l
java -cp "$BC_FIPS:$JMH_JAR" org.openjdk.jmh.Main WriteFormatV2Benchmark -jvmArgsAppend "-Xmx4g -XX:G1HeapRegionSize=4m"
```
