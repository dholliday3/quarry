#!/usr/bin/env bash
# Runs the search benchmark on this machine in one command.
#
#   bench/run-local.sh scifact              one BEIR dataset, real embeddings
#   bench/run-local.sh scifact nfcorpus     several
#   bench/run-local.sh synthetic 100k       the synthetic corpus (10k, 100k, 1m)
#   bench/run-local.sh all                  scifact, nfcorpus, fiqa and synthetic 100k
#   bench/run-local.sh scifact -- -queries 50
#                                           anything after -- goes to quarry-bench run
#
# Postgres: QUARRY_BENCH_DATABASE_URL, or else a ParadeDB container
# (quarry-bench-pg, port QUARRY_BENCH_PG_PORT, default 54329) started with
# docker and left running for the next run.
#
# Embeddings, for BEIR datasets only: QUARRY_BENCH_EMBED_URL (an
# OpenAI-compatible base url, such as http://127.0.0.1:8080/v1),
# QUARRY_BENCH_EMBED_MODEL and QUARRY_BENCH_EMBED_KEY; or else Text
# Embeddings Inference with BAAI/bge-small-en-v1.5 on the CPU
# (quarry-bench-tei, port QUARRY_BENCH_TEI_PORT, default 8080), started with
# docker and left running. Queries get bge's prefix unless
# QUARRY_BENCH_QUERY_PREFIX says otherwise (set it empty for none). Model
# vectors are kept in bench/embed-cache, so a rerun embeds nothing twice.
# The synthetic corpus uses the offline hash embedder.
#
# Datasets are fetched into bench/data with bench/fetch-beir.sh. Each run
# prints its markdown report; reports and JSON are kept under
# bench/results/<time>/. The exit status is 1 when a gate failed and 2 when
# a run could not finish.
set -euo pipefail

cd "$(dirname "$0")/.."

bge_prefix="Represent this sentence for searching relevant passages: "
pg_image="paradedb/paradedb:0.28.0-pg17"
tei_image="${QUARRY_BENCH_TEI_IMAGE:-ghcr.io/huggingface/text-embeddings-inference:cpu-1.8}"
tei_model="BAAI/bge-small-en-v1.5"

usage() {
	sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'
	exit 2
}

say() { printf 'run-local: %s\n' "$*" >&2; }
die() {
	say "$*"
	exit 2
}

# Targets: BEIR dataset names, and synthetic tiers.
beir=()
synth=()
extra=()
[[ $# -gt 0 ]] || usage
while [[ $# -gt 0 ]]; do
	case "$1" in
	-h | --help) usage ;;
	--)
		shift
		extra=("$@")
		break
		;;
	all)
		beir+=(scifact nfcorpus fiqa)
		synth+=(100k)
		;;
	synthetic)
		if [[ $# -gt 1 && "$2" =~ ^[0-9]+[kKmM]?$ ]]; then
			synth+=("$2")
			shift
		else
			synth+=(100k)
		fi
		;;
	-*) die "unknown option $1; pass quarry-bench flags after --" ;;
	*) beir+=("$1") ;;
	esac
	shift
done

need_docker() {
	command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1 || die "$1"
}

# start_container NAME ARGS... starts a container, or reuses one by that name.
start_container() {
	local name="$1"
	shift
	if [[ -n "$(docker ps -q --filter "name=^${name}\$")" ]]; then
		say "using the running container $name"
	elif [[ -n "$(docker ps -aq --filter "name=^${name}\$")" ]]; then
		say "starting the stopped container $name"
		docker start "$name" >/dev/null
	else
		say "starting $name"
		docker run -d --name "$name" "$@" >/dev/null
	fi
}

# Postgres.
db_url="${QUARRY_BENCH_DATABASE_URL:-}"
if [[ -z "$db_url" ]]; then
	need_docker "set QUARRY_BENCH_DATABASE_URL, or install docker to start ParadeDB"
	port="${QUARRY_BENCH_PG_PORT:-54329}"
	start_container quarry-bench-pg -p "127.0.0.1:$port:5432" -e POSTGRES_HOST_AUTH_METHOD=trust "$pg_image"
	say "waiting for Postgres"
	for _ in $(seq 120); do
		if docker exec quarry-bench-pg pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1; then
			break
		fi
		sleep 1
	done
	docker exec quarry-bench-pg pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1 || die "Postgres did not start; see docker logs quarry-bench-pg"
	db_url="postgres://postgres@127.0.0.1:$port/postgres?sslmode=disable"
fi
export QUARRY_BENCH_DATABASE_URL="$db_url"

# Embeddings, only when a BEIR dataset is asked for.
embed_args=()
if [[ ${#beir[@]} -gt 0 ]]; then
	embed_url="${QUARRY_BENCH_EMBED_URL:-}"
	embed_model="${QUARRY_BENCH_EMBED_MODEL:-}"
	if [[ -z "$embed_url" ]]; then
		need_docker "set QUARRY_BENCH_EMBED_URL and QUARRY_BENCH_EMBED_MODEL, or install docker to start Text Embeddings Inference"
		port="${QUARRY_BENCH_TEI_PORT:-8080}"
		start_container quarry-bench-tei -p "127.0.0.1:$port:80" "$tei_image" --model-id "$tei_model" --auto-truncate
		say "waiting for Text Embeddings Inference (the first start downloads the model)"
		for _ in $(seq 200); do
			if curl -fs "http://127.0.0.1:$port/health" >/dev/null 2>&1; then
				break
			fi
			sleep 3
		done
		curl -fs "http://127.0.0.1:$port/health" >/dev/null 2>&1 || die "Text Embeddings Inference did not start; see docker logs quarry-bench-tei"
		embed_url="http://127.0.0.1:$port/v1"
		embed_model="$tei_model"
	fi
	[[ -n "$embed_model" ]] || die "QUARRY_BENCH_EMBED_URL needs QUARRY_BENCH_EMBED_MODEL"
	# QUARRY_BENCH_EMBED_KEY is read by quarry-bench itself.
	embed_args=(-embedder openai -embed-url "$embed_url" -embed-model "$embed_model"
		-embed-cache bench/embed-cache -query-prefix "${QUARRY_BENCH_QUERY_PREFIX-$bge_prefix}")
	bench/fetch-beir.sh "${beir[@]}"
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
say "building quarry-bench"
go build -o "$tmp/quarry-bench" ./cmd/quarry-bench

out="bench/results/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$out"
status=0
jsons=()

# run NAME ARGS... runs quarry-bench, keeping its results under $out.
run() {
	local name="$1"
	shift
	say "running $name"
	local code=0
	"$tmp/quarry-bench" run "$@" ${extra[@]+"${extra[@]}"} -out "$out/$name.json" -md "$out/$name.md" >/dev/null || code=$?
	if [[ -f "$out/$name.json" ]]; then
		jsons+=("$out/$name.json")
	fi
	if [[ -f "$out/$name.md" ]]; then
		printf '\n## %s\n\n' "$name"
		cat "$out/$name.md"
	fi
	if [[ $code -ne 0 ]]; then
		say "$name: quarry-bench exited with status $code"
		if [[ $code -gt $status ]]; then
			status=$code
		fi
	fi
}

for ds in ${beir[@]+"${beir[@]}"}; do
	run "$ds" -dataset "bench/data/$ds" "${embed_args[@]}"
done
for tier in ${synth[@]+"${synth[@]}"}; do
	run "synthetic-$tier" -passages "$tier"
done

if [[ ${#jsons[@]} -gt 1 ]]; then
	printf '\n## Side by side\n\n'
	"$tmp/quarry-bench" compare "${jsons[@]}" | tee "$out/compare.md"
fi
say "results in $out"
exit "$status"
